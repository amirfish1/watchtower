"""A closed ticket's future evidence is watched, never parked or reopened."""
import io
import json
from pathlib import Path
from runpy import run_path
import shlex
import sys
import time
from types import SimpleNamespace

import pytest

from tests.test_owner_view import _load, _ticket
from watchtower import watches


@pytest.fixture(params=["file", "github"])
def env(request, tmp_path, monkeypatch):
    loaded = _load(tmp_path, monkeypatch, request.param)
    monkeypatch.setattr(watches, "_path", lambda: tmp_path / "watches.json")
    return loaded


def check(tmp_path, result=None):
    receipt = tmp_path / "receipt.json"
    receipt.write_text(json.dumps(result or {"status": "pending", "evidence": "no qualifying records"}))
    command = shlex.join([sys.executable, "-c", "from pathlib import Path; print(Path('receipt.json').read_text())"])
    watches.register("natural-check", command=command, cwd=str(tmp_path), where="test host",
                     schedule="daemon every minute", every=60, queue="WATCH-FAIL")
    return receipt


def close(env, tmp_path):
    q, cli, _a, _ov, name = env
    ref = _ticket(q, name)
    assert cli.main(["close", ref, "--worker", "w1", "--summary", "Verified source; watching natural behavior",
                     "--no-code", "--caveat", "Natural behavior remains unverified", "--watch", "natural-check"]) == 0
    return ref


def test_unknown_watch_refuses_close_without_mutation(env):
    q, cli, _a, _ov, name = env
    ref = _ticket(q, name)
    before = q.get(ref)
    assert cli.main(["close", ref, "--worker", "w1", "--summary", "fixed", "--no-code", "--watch", "missing"]) == 1
    assert q.get(ref) == before


def test_watch_roundtrip_pending_real_pass_and_permanent_regression(env, tmp_path):
    q, _cli, _a, ov, _name = env
    receipt = check(tmp_path)
    ref = close(env, tmp_path)
    item = q.get(ref)
    assert item["resolution"]["watches"][0]["origin"] == ref
    assert not item.get("deferred_until") and not item.get("release_wait")
    assert ov.build([item])["watched"][0]["last"]["status"] == "not-run"
    result = watches.run("natural-check", items=[item])[0]
    assert result["status"] == "pending" and watches.owner_rows([item])
    receipt.write_text(json.dumps(dict(status="pass", real_data=False, evidence="fixture only")))
    assert watches.run("natural-check", items=[item])[0]["status"] == "pending"
    assert watches.owner_rows([item])
    receipt.write_text(json.dumps(dict(status="pass", real_data=True, evidence="production record 123")))
    assert watches.run("natural-check", items=[item])[0]["status"] == "pass"
    assert not watches.owner_rows([item])
    # First real pass clears attention, not the permanent regression check.
    receipt.write_text(json.dumps(dict(status="fail", real_data=True, evidence="production record 124 violates assertion")))
    fail = watches.run("natural-check", items=[item])[0]
    again = watches.run("natural-check", items=[item])[0]
    assert fail["failure_ref"] == again["failure_ref"]
    new = q.get(fail["failure_ref"])
    from watchtower import related
    assert any(link["ref"] == ref and link["kind"] == "earlier-attempt" for link in related.links(new))
    assert new["dedupe_key"].startswith(f"watch:{ref}:natural-check:")
    assert q.get(ref)["status"] == "closed"
    assert not q.get(ref).get("needs_input")


def test_real_pending_allows_a_new_failure_after_the_previous_ticket_closes(env, tmp_path):
    q, *_ = env
    receipt = check(tmp_path)
    ref = close(env, tmp_path)
    items = [q.get(ref)]

    def run(status, real_data, evidence):
        receipt.write_text(json.dumps(dict(status=status, real_data=real_data, evidence=evidence)))
        return watches.run("natural-check", items=items)[0]

    first = run("fail", False, "query HTTP 504")["failure_ref"]
    assert q.close(first, resolution="Upstream outage resolved")["status"] == "closed"
    assert run("pending", False, "no data available")["status"] == "pending"
    assert run("fail", False, "query HTTP 504")["failure_ref"] == first

    pending = run("pending", True, "query healthy; no qualifying event")
    assert pending["status"] == "pending" and pending["real_data"] is True
    assert not pending.get("failure_ref")
    assert watches.owner_rows(items)[0]["last"]["status"] == "pending"
    # An existing registry has the pending receipt from before this fix.
    with watches._lock():
        data = watches._load()
        binding = data["bindings"][ref + ":natural-check"]
        binding.pop("pending_after_failure", None)
        watches._save(data)

    assert run("fail", False, "query HTTP 504")["failure_ref"] == first
    new = run("fail", True, "new diagnostic")["failure_ref"]
    assert new != first and q.get(new)["status"] == "open"
    assert q.get(first)["status"] == q.get(ref)["status"] == "closed"
    assert run("fail", True, "new diagnostic")["failure_ref"] == new
    assert run("pending", True, "healthy again")["status"] == "pending"
    assert run("fail", True, "another new diagnostic")["failure_ref"] == new
    assert q.close(new, resolution="Diagnostic resolved")["status"] == "closed"
    assert run("fail", True, "new diagnostic")["failure_ref"] == new
    assert run("fail", True, "another new diagnostic")["failure_ref"] != new


def test_still_red_watch_files_new_evidence_after_its_ticket_closes(env, tmp_path):
    """WT-125: OPS-1050 closed while red, then new lost rows reused it."""
    q, *_ = env
    receipt = check(tmp_path)
    ref = close(env, tmp_path)
    items = [q.get(ref)]

    def run(evidence):
        receipt.write_text(json.dumps(dict(status="fail", real_data=True, evidence=evidence)))
        return watches.run("natural-check", items=items)[0]["failure_ref"]

    def rows(*ids, eligible=956, at="2026-11-23T04:02:42Z"):
        return str(dict(since=at, eligible=eligible, counts=dict(pending=len(ids)), rows=list(ids)))

    first = run(rows("8ea066ff"))
    assert run(rows("8ea066ff")) == first
    assert q.close(first, resolution="Investigated 8ea066ff; retained")["status"] == "closed"
    # The filed evidence stays on the closed alert: closing does not re-alert,
    # and neither do rolling counts or window timestamps.
    assert run(rows("8ea066ff")) == first
    assert run(rows("8ea066ff", eligible=1227, at="2026-11-26T04:02:42.5+00:00")) == first
    new = run(rows("8ea066ff", "99ae28f7", "07c55845"))
    assert new != first and q.get(new)["status"] == "open"
    assert q.get(first)["status"] == q.get(ref)["status"] == "closed"
    assert run(rows("8ea066ff", "99ae28f7", "07c55845")) == new
    # Changes absorbed by an open alert were never filed, so they surface
    # once it closes rather than being swallowed with it.
    assert run(rows("8ea066ff", "99ae28f7", "07c55845", "0d0d")) == new
    assert q.close(new, resolution="Investigated")["status"] == "closed"
    assert run(rows("8ea066ff", "99ae28f7", "07c55845", eligible=2000)) == new
    third = run(rows("8ea066ff", "99ae28f7", "07c55845", "0d0d"))
    assert third not in (first, new) and q.get(third)["status"] == "open"


@pytest.mark.parametrize("env", ["file"], indirect=True)
@pytest.mark.parametrize("legacy_registry", [False, True])
def test_flapping_watch_returns_to_its_unclosed_ticket(env, tmp_path, legacy_registry):
    """WT-176: a load dip mid-repair filed OPS-2222 beside in-progress OPS-2221."""
    q, *_ = env
    receipt = check(tmp_path)
    ref = close(env, tmp_path)

    def run(status, evidence):
        receipt.write_text(json.dumps(dict(status=status, real_data=True, evidence=evidence)))
        items = [q.get(ref), *q.list_items(project="WATCH-FAIL")]
        return watches.run("natural-check", items=items)[0].get("failure_ref")

    def passes():
        run("pass", "load1 9.09")
        if legacy_registry:  # The pass was recorded before the field existed.
            with watches._lock():
                data = watches._load()
                data["bindings"][ref + ":natural-check"].pop("cleared_failure_ref", None)
                watches._save(data)

    def flaps(alert):
        return [e["text"] for e in q.get(alert)["history"]
                if e.get("text", "").startswith(watches._FLAP_PREFIX)]

    first = run("fail", "load1 22.5")
    assert q.claim_by_ref(first, "ops-worker")["status"] == "in_progress"
    passes()
    assert run("fail", "load1 31.2") == first
    # Still red after returning: the ticket's own episode is in force again.
    assert run("fail", "load1 33.0") == first
    passes()
    run("pass", "load1 8.0")
    assert run("fail", "load1 40.0") == first
    assert [t["ref"] for t in q.list_items(project="WATCH-FAIL")] == [first]
    assert q.get(first)["status"] == "in_progress"
    # Repeats differing only in numbers add one comment; a new kind adds another.
    assert len(flaps(first)) == 1 and "31.2" in flaps(first)[0]
    passes()
    assert run("fail", "swap exhausted") == first
    assert len(flaps(first)) == 2 and "swap exhausted" in flaps(first)[1]

    # Closed, then red again after a pass: a new incident gets a new ticket.
    passes()
    assert q.close(first, resolution="Load repaired")["status"] == "closed"
    second = run("fail", "load1 22.5")
    assert second != first and q.get(second)["status"] == "open"
    assert run("fail", "load1 22.5") == second
    passes()
    assert run("fail", "load1 22.5") == second
    # Closing it while red still re-alerts only for materially new evidence.
    assert q.close(second, resolution="Load repaired")["status"] == "closed"
    assert run("fail", "load1 25.0") == second
    third = run("fail", "disk full")
    assert third not in (first, second) and q.get(third)["status"] == "open"


@pytest.mark.parametrize("env", ["file"], indirect=True)
def test_replaced_watch_does_not_return_to_the_old_revisions_ticket(env, tmp_path):
    q, *_ = env
    receipt = check(tmp_path, dict(status="fail", real_data=True, evidence="old rule"))
    item = q.get(close(env, tmp_path))
    first = watches.run("natural-check", items=[item])[0]["failure_ref"]
    receipt.write_text(json.dumps(dict(status="pass", real_data=True, evidence="ok")))
    watches.run("natural-check", items=[item])
    command = shlex.join(["cat", "receipt.json"])
    watches.register("natural-check", command=command, cwd=str(tmp_path), where="test host",
                     schedule="daemon every minute", every=60, queue="WATCH-FAIL",
                     replace=True, reason="new rule")
    receipt.write_text(json.dumps(dict(status="fail", real_data=True, evidence="new rule")))
    assert watches.run("natural-check", items=[item])[0]["failure_ref"] != first


@pytest.mark.parametrize("env", ["file"], indirect=True)
def test_generic_failure_does_not_return_to_a_hosted_ci_incident(env, tmp_path):
    q, *_ = env
    evidence = dict(url="https://github.com/o/r/actions/runs/123", attempt=1,
                    conclusion="failure", checks={"unit": "failure"})
    receipt = check(tmp_path)
    ref = close(env, tmp_path)
    # A pre-incident-key alert for this run is still open and gets adopted.
    old = q.enqueue(project="WATCH-FAIL", source="wt-watch", title="Existing CI alert",
                    dedupe_key=f"watch:{ref}:natural-check:0",
                    note=f"Command: old\nEvidence: {evidence}{watches._FAILURE_FOOTER}")

    def run(status, value):
        receipt.write_text(json.dumps(dict(status=status, real_data=True, evidence=value)))
        return watches.run("natural-check", items=[q.get(ref), q.get(old["ref"])])[0].get("failure_ref")

    assert run("fail", evidence) == old["ref"]
    run("pass", "green")
    assert run("fail", "runner unreachable") != old["ref"]
    run("pass", "green")
    assert run("fail", evidence) == old["ref"]


def test_material_change_ignores_volatile_numbers_and_clipped_tokens():
    def filed(evidence):
        return dict(note=f"Check: x\nEvidence: {evidence}{watches._FAILURE_FOOTER}")

    gate = "{'gates': [{'kind': 'list_read', 'status': '%s', 'samples': %d, 'p95_ms': %.1f}]}"
    assert not watches._material_change(filed(gate % ("fail", 849, 295.0)), gate % ("fail", 245, 279.5))
    assert watches._material_change(filed(gate % ("pass", 849, 295.0)), gate % ("fail", 849, 295.0))
    assert watches._material_change(filed("run 2050e112 failed"), "run 7968d6a5 failed")
    assert not watches._material_change(dict(note="no evidence marker"), "anything")
    long = "rows " + "x" * 3990 + " at 2026-11-25T07:00:00Z total 12345"
    cut = long.index("2026-11-25") + len("2026-11")  # clip inside the timestamp
    clipped = dict(note="Check: x\nEvidence: " + long[:cut] + "…")
    assert long[:cut].endswith(" at 2026-11")
    assert not watches._material_change(clipped, long.replace("2026-11-25T07", "2026-11-26T09"))
    assert watches._material_change(clipped, long.replace("rows ", "cols "))


def boot_receipt(tag, status="pass"):
    pair = dict(initial=dict(status=200, etag=tag), repeated=dict(status=304, etag=tag))
    probes = dict(loopback=dict(status=status, pair=pair), tailnet=dict(status="pass", pair=pair))
    return dict(reasons=["boot p95 over budget"], warm=dict(boot_id="z407o7"),
                documents=dict(probes=probes))


def test_boot_legacy_note_compares_only_diagnostic_etags():
    old = str(boot_receipt('"p-old-br"'))
    current = boot_receipt('"p-new-br"')
    for filed in (old + watches._FAILURE_FOOTER, old[:old.index("tailnet")] + "…",
                  old[:old.index("old") + 1] + "…"):
        prior = dict(note="Check: boot\nEvidence: " + filed, status="closed")
        assert not watches._should_rearm(prior, current, True, {})
        assert watches._material_change(prior, boot_receipt("new", "fail"))
        assert watches._material_change(prior, dict(current, reasons=["other failure"]))
        assert watches._material_change(prior, dict(current, warm=dict(boot_id="another")))
    current["documents"]["probes"]["tailnet"]["status"] = "fail"
    assert watches._material_change(prior, current)
    failed = dict(note="Check: boot\nEvidence: " + str(boot_receipt("old", "fail")))
    assert watches._material_change(failed, boot_receipt("new", "fail"))
    assert watches._material_change(dict(note="x\nEvidence: {'etag': 'old'}"), dict(etag="new"))


@pytest.mark.parametrize("format_", ["legacy", "original_digest", "digest"])
def test_boot_rankings_rearm_only_for_material_changes(format_):
    def receipt(sample):
        slow = dict(ms=4239, boot_id="z407o7")
        passing = dict(ms=sample, boot_id=f"passing-{sample}")
        return dict(all=dict(p95_budget_ms=3000, p95_ms=4239),
                    warm=dict(p95_budget_ms=3000, slowest=[slow, passing]),
                    cold=dict(slowest=[passing]),
                    reasons=["CCC-attributable boot p95 4239 ms > 3000"],
                    documents=boot_receipt(str(sample))["documents"],
                    network_bound=dict(boots=[dict(ms=500, boot_id="net")]),
                    service_worker=dict(slowest=[dict(ms=500, sw_ms=80, boot_id="sw")]))

    old = receipt(389)
    header = "Check: boot"
    if format_ != "legacy":
        digest = watches._boot_digest(old, include_passing=format_ == "original_digest", version=2)
        version = "v2:" if format_ == "digest" else ""
        header += f"\nBoot diagnostic: {version}{digest}"
    body = str(old)
    if format_ != "legacy":
        body = body[:body.index("loopback")] + "…"
    prior = dict(note=header + "\nEvidence: " + body, status="closed")
    current = receipt(617)
    assert not watches._should_rearm(prior, current, True, {})
    assert current == receipt(617)
    for group in ("warm", "cold"):
        changed = receipt(617)
        changed[group]["slowest"][-1] = dict(ms=3001, boot_id="another")
        assert watches._material_change(prior, changed)
    changed = receipt(617)
    changed["warm"]["slowest"][0]["boot_id"] = "replacement"
    assert watches._material_change(prior, changed)
    assert watches._material_change(prior, dict(current, reasons=["different failure"]))
    for group, key in (("network_bound", "boots"), ("service_worker", "slowest")):
        changed = receipt(617)
        changed[group][key][0]["boot_id"] = "new"
        assert watches._material_change(prior, changed)
    current["documents"]["probes"]["tailnet"]["status"] = "fail"
    assert watches._material_change(prior, current)


@pytest.mark.parametrize("version", [2, 3])
def test_boot_passing_diagnostics_expire_without_rearming(version):
    def receipt():
        data = boot_receipt("tag")
        data["all"] = dict(p95_budget_ms=3000, p95_ms=4239)
        data["warm"]["full_page_boots"] = 0
        data["documents"]["large_transfers"] = []
        data["service_worker"] = dict(delay_threshold_ms=50, max_ms=None, slowest=[])
        return data

    old = receipt()
    old["warm"]["full_page_boots"] = 1
    old["documents"]["large_transfers"].append(dict(ms=315, boot_id="kidxx5"))
    old["service_worker"].update(max_ms=49, slowest=[dict(ms=500, sw_ms=49, boot_id="fast")])
    before = str(old)
    digest = watches._boot_digest(old, version=version)
    header = f"Boot diagnostic: v{version}:{digest}\nEvidence: "
    prior = dict(note=header + before.split("large_transfers")[0] + "…", status="closed")
    if version == 2:
        assert watches._material_change(prior, receipt())  # unverifiable clipped body
        prior["text"] = header + before + "\nInvestigate this regression"
    assert not watches._should_rearm(prior, receipt(), True, {})
    assert str(old) == before
    for row in (dict(ms=3001), dict(ms=315, recent_sessions_ms=4000), dict(ms=None)):
        changed = receipt()
        changed["documents"]["large_transfers"].append(dict(row, boot_id="new"))
        assert watches._material_change(prior, changed)
    changed = receipt()
    changed["service_worker"]["slowest"].append(dict(ms=500, sw_ms=50, boot_id="delay"))
    assert watches._material_change(prior, changed)
    changed = receipt()
    changed["documents"]["probes"]["tailnet"]["status"] = "fail"
    assert watches._material_change(prior, changed)


@pytest.mark.parametrize("version", [2, 3])
def test_boot_only_verified_passing_network_expiry_is_ignored(version):
    def receipt(*rows, total=15):
        data = boot_receipt("tag")
        data["all"] = dict(p95_budget_ms=3000, p95_ms=4239)
        data["network_bound"] = dict(n=len(rows), of=total, fail_share=0.25, boots=list(rows))
        return data

    def filed(data):
        key = watches._boot_digest(data, version=version)
        header = f"Boot diagnostic: v{version}:{key}\nEvidence: "
        return dict(note=header + "…", text=header + str(data), status="closed")

    fast = dict(boot_id="ewg8r1", ms=1249)
    other = dict(boot_id="other", ms=1100)
    prior = filed(receipt(fast))
    current = receipt()
    before = str((prior, current))
    assert not watches._should_rearm(prior, current, True, {})
    assert str((prior, current)) == before
    assert not watches._material_change(filed(receipt(fast, other)), receipt(other))
    assert watches._material_change(dict(prior, text=""), current)
    assert watches._material_change(dict(prior, text=prior["text"].replace("ewg8r1", "x")), current)
    assert watches._material_change(prior, receipt(other))
    assert watches._material_change(filed(current), receipt(fast))
    assert watches._material_change(filed(receipt(dict(fast, ms=3001))), current)
    third = dict(boot_id="third", ms=1050)
    assert watches._material_change(filed(receipt(fast, other, third, total=10)), current)
    four = receipt(fast, other, third, dict(boot_id="four", ms=1020), total=16)
    assert watches._material_change(filed(four), receipt(other, third, four["network_bound"]["boots"][-1], total=10))
    current["documents"]["probes"]["tailnet"]["status"] = "fail"
    assert watches._material_change(prior, current)


def test_boot_rearm_uses_full_filed_diagnostic_beyond_clip(env, tmp_path):
    q, *_ = env
    receipt = check(tmp_path)
    ref = close(env, tmp_path)

    def run(evidence):
        receipt.write_text(json.dumps(dict(status="fail", real_data=True, evidence=evidence)))
        result = watches.run("natural-check", items=[q.get(ref)])[0]
        assert result["evidence"] == evidence
        return result["failure_ref"]

    old = dict(padding="x" * 4100, **boot_receipt("old"))
    first = run(old)
    assert "z407o7" not in q.get(first)["note"]
    q.close(first, resolution="Investigated slow boot")
    current = dict(padding=old["padding"], **boot_receipt("new"))
    assert run(current) == first
    current["documents"]["probes"]["tailnet"]["status"] = "fail"
    second = run(current)
    assert second != first
    q.close(second, resolution="Investigated failed probe")
    current["warm"]["boot_id"] = "another"
    assert run(current) != second


def test_startup_watch_realerts_only_for_new_failed_launches(env, tmp_path, monkeypatch):
    q, *_ = env
    check(tmp_path)
    watches.register("natural-check", command="python3 -m watchtower.startup_check --since 2026-11-26T14:07:26Z",
                     cwd=str(tmp_path), where="test host", schedule="daemon every minute", every=60,
                     queue="WATCH-FAIL", replace=True, reason="exercise startup evidence")
    ref = close(env, tmp_path)
    items = [q.get(ref)]

    def run(samples, *failed):
        evidence = json.dumps(dict(samples=samples, slow_or_unclaimed=list(failed), threshold_s=30))
        monkeypatch.setattr(watches, "_execute", lambda _: dict(status="fail", real_data=True, evidence=evidence))
        result = watches.run("natural-check", items=items)[0]
        assert result["evidence"] == evidence
        return result["failure_ref"]

    first_launch = dict(ref="CCC-850", worker="ccc-82096473", age_s=336, enqueue_to_claim_s=None)
    healthy = [dict(ref="CCC-844"), dict(ref="CCC-846")]
    first = run(healthy, first_launch)
    assert q.close(first, resolution="Repaired filer lifetime")["status"] == "closed"
    # WT-144: CCC-844 aged out of the window. The failed launch did not change.
    assert run(healthy[1:], dict(first_launch, age_s=25576)) == first
    assert run([dict(ref="WT-144")], dict(first_launch, enqueue_to_claim_s=41)) == first

    second_launch = dict(first_launch, worker="ccc-next")
    second = run([], first_launch, second_launch)
    assert second != first and q.get(second)["status"] == "open"
    assert "CCC-844" not in q.get(first)["note"]
    assert q.close(second, resolution="Investigated second launch")["status"] == "closed"
    # Aging out a failed launch does not make the remaining failure new.
    assert run([], second_launch) == second


def test_shared_watch_rearms_once_when_originals_change(env, tmp_path):
    from watchtower import related

    q, *_ = env
    receipt = check(tmp_path, dict(status="fail", real_data=False, evidence="outage"))
    ref = close(env, tmp_path)
    second = close(env, tmp_path)
    original = q.get(ref)
    other = q.get(second)
    first, again = watches.run("natural-check", items=[original, other])
    assert first["failure_ref"] == again["failure_ref"]
    assert q.close(first["failure_ref"], resolution="Outage resolved")["status"] == "closed"

    receipt.write_text(json.dumps(dict(status="pending", real_data=True, evidence="healthy read")))
    assert {row["status"] for row in watches.run("natural-check", items=[original, other])} == {"pending"}
    third = close(env, tmp_path)
    later = q.get(third)
    # The first binding is temporarily ineligible when a new sibling joins.
    reopened = dict(original, status="open")
    before_failure = watches.sync([later])
    receipt.write_text(json.dumps(dict(status="fail", real_data=True, evidence="distinct regression")))
    results = watches.run("natural-check", items=[reopened, other, later])
    assert {row["origin"] for row in results} == {second, third}
    new = results[0]["failure_ref"]
    assert new != first["failure_ref"] and q.get(new)["status"] == "open"
    assert {row["failure_ref"] for row in results} == {new}
    # Replay from the registry state before the receipt write. The queue has
    # already committed the replacement ticket.
    with watches._lock():
        watches._save(before_failure)
    results = watches.run("natural-check", items=[original, other, later])
    assert {row["failure_ref"] for row in results} == {new}
    assert {link["ref"] for link in related.links(q.get(new))} == {ref, second, third}
    assert all(q.get(origin)["status"] == "closed" for origin in (ref, second, third))


@pytest.mark.parametrize("env", ["file"], indirect=True)
def test_shared_watch_failure_preserves_links_with_bounded_queue_writes(env, tmp_path, monkeypatch):
    from watchtower import related

    q, *_ = env
    check(tmp_path, dict(status="fail", real_data=True, evidence="shared outage"))
    refs = [close(env, tmp_path) for _ in range(80)]
    originals = [q.get(ref) for ref in refs]
    queue_writes = []
    save = q._save_unlocked

    def count_write(data):
        queue_writes.append(1)
        save(data)

    monkeypatch.setattr(q, "_save_unlocked", count_write)
    results = watches.run("natural-check", items=originals)
    failures = {result["failure_ref"] for result in results}
    failure_ref, = failures
    failure = q.get(failure_ref)
    links = related.links(failure)
    assert failure["depth"] == "deep"
    assert len(links) == len(refs)
    assert {link["ref"] for link in links} == set(refs)
    assert all(link["kind"] == "earlier-attempt" and "shared outage" in link["evidence"] for link in links)
    # Filing, depth promotion, and link persistence must not scale with the
    # number of tickets sharing one execution group.
    assert len(queue_writes) <= 3

    watches.run("natural-check", items=originals)
    replayed = q.get(failure_ref)
    assert related.links(replayed) == links
    assert len([event for event in replayed["history"]
                if event.get("text", "").startswith(related.LINK_MARKER)]) == len(refs)


def test_schedule_changes_only_check_cadence_not_original_state(env, tmp_path):
    q, *_ = env
    check(tmp_path)
    ref = close(env, tmp_path)
    item = q.get(ref)
    assert watches.run(now=1000, items=[item])
    assert watches.run(now=1030, items=[item]) == []
    assert watches.run(now=1060, items=[item])
    assert q.get(ref)["status"] == "closed"


def test_registered_spec_is_immutable(env, tmp_path):
    check(tmp_path)
    with pytest.raises(ValueError, match="immutable"):
        watches.register("natural-check", command="true", cwd=str(tmp_path), where="test host",
                         schedule="every minute", every=60, queue="WATCH-FAIL")


def test_broken_runtime_source_returns_error_instead_of_silent_skip(env, tmp_path):
    q, *_ = env
    check(tmp_path)
    ref = close(env, tmp_path)
    # A registered working directory can disappear after registration.
    original = watches._execute
    spec = watches.snapshots(['natural-check'], ref)[0]
    spec['cwd'] = str(tmp_path/'gone')
    result = original(spec)
    assert result['status'] == 'error' and result['real_data'] is False
    with pytest.raises(ValueError, match='not registered'):
        watches.run('missing', items=[q.get(ref)])


def test_issue_body_cannot_introduce_or_change_an_executable_check(env, tmp_path):
    q, *_ = env
    check(tmp_path)
    ref = close(env, tmp_path)
    item = q.get(ref)
    item['resolution']['watches'][0]['command'] = 'touch SHOULD_NOT_EXIST'
    assert watches.run(items=[item]) == []
    assert not (tmp_path/'SHOULD_NOT_EXIST').exists()
    item['resolution']['watches'][0]['name'] = 'unregistered'
    assert watches.run(items=[item]) == []
    assert not watches._load()['bindings']
    assert watches.owner_rows([item])[0]['last']['status'] == 'not-run'


def test_pending_watch_reaches_digest_warning_with_result_then_real_pass_removes_it(env, tmp_path, monkeypatch):
    q, _cli, _a, ov, _name = env
    receipt = check(tmp_path)
    ref = close(env, tmp_path)
    item = q.get(ref)
    watches.run('natural-check', items=[item])
    # The existing morning digest consumes snapshot warnings.
    monkeypatch.setattr(ov.q, 'list_items', lambda *a, **k: [item])
    from watchtower import related
    monkeypatch.setattr(related, 'cached_tickets', lambda: ([], {}))
    view = ov.snapshot()
    warning = next(w for w in view['warnings'] if f'Watching closed {ref}' in w)
    assert 'natural-check' in warning and 'test host' in warning
    assert 'pending' in warning and 'no qualifying records' in warning
    assert 'no qualifying records' in ov.render(view)
    receipt.write_text(json.dumps(dict(status='pass', real_data=True, evidence='natural production event')))
    watches.run('natural-check', items=[item])
    assert not any('Watching closed' in w for w in ov.snapshot()['warnings'])


def test_custom_queue_store_isolates_watch_registry(tmp_path, monkeypatch):
    monkeypatch.setenv('WATCHTOWER_STORE', str(tmp_path/'isolated.json'))
    assert watches._path() == tmp_path/'isolated.watches.json'
    assert not watches._load()['bindings']


def test_checks_and_owner_visibility_outlive_closed_display_retention(env, tmp_path):
    q, *_ = env
    receipt = check(tmp_path)
    ref = close(env, tmp_path)
    watches.run('natural-check', items=[q.get(ref)])
    assert watches.owner_rows([])[0]['ref'] == ref
    assert watches.owner_rows([], project='OTHER') == []
    # The original ages out of the poller's closed list; registration is durable.
    receipt.write_text(json.dumps(dict(status='fail', real_data=True, evidence='new natural regression')))
    result = watches.run('natural-check', items=[])[0]
    new = q.get(result['failure_ref'])
    from watchtower import related
    assert any(link['ref'] == ref for link in related.links(new))
    assert q.get(ref)['status'] == 'closed'


def test_default_run_uses_raw_inventory_without_ticket_conversion(env, tmp_path, monkeypatch):
    q, *_ = env
    check(tmp_path)
    ref = close(env, tmp_path)
    item = q.get(ref)
    monkeypatch.setattr(watches, 'inventory', lambda: ([item], []))
    monkeypatch.setattr(q, 'list_items', lambda *a, **k: pytest.fail('full ticket conversion on watch path'))
    assert watches.run('natural-check')[0]['status'] == 'pending'


def test_legacy_resolution_cannot_prevent_other_registered_checks_or_owner_view(env, tmp_path):
    q, *_ = env
    check(tmp_path)
    ref = close(env, tmp_path)
    watched = q.get(ref)
    legacy = dict(ref='OLD-1', project='OLD', status='closed', resolution='historical outcome')
    # Raw inventories deliberately retain the old on-disk representation.
    results = watches.run('natural-check', items=[legacy, watched])
    assert len(results) == 1 and results[0]['origin'] == ref
    rows = watches.owner_rows([legacy, watched])
    assert len(rows) == 1 and rows[0]['ref'] == ref


def test_inventory_retains_github_update_time_for_claim_lease(env, monkeypatch):
    from watchtower import config, github_backend as gh
    q, *_ = env
    monkeypatch.setattr(config, 'all_queues', lambda: {'G': {'backend':'github','github_repo':'owner/repo'}})
    monkeypatch.setattr(config, 'github_queues_for_repo', lambda repo: ['G'])
    monkeypatch.setattr(gh, '_read_persisted_list_cache', lambda: {'owner/repo:open': {
        'at': 0, 'data': [{'number':1, 'title':'Active claim', 'body':'', 'labels':[],
                          'state':'OPEN', 'createdAt':'2026-01-01T00:00:00Z',
                          'updatedAt':'2026-11-17T17:25:00Z'}]}})
    items, _ = watches.inventory()
    assert next(i for i in items if i['ref']=='G-1')['updated_at']=='2026-11-17T17:25:00Z'


def test_inherited_origin_shares_execution_and_receipt(env, tmp_path, monkeypatch):
    q, *_ = env
    check(tmp_path)
    ref = close(env, tmp_path)
    item = q.get(ref)
    other = dict(item, ref='COPY-551')
    # Actual CCC-551 defect: duplicate close retained CCC-550's origin.
    assert other['resolution']['watches'][0]['origin'] == ref
    calls = []
    monkeypatch.setattr(watches, '_execute', lambda spec: calls.append(spec) or dict(
        status='pending', real_data=True, evidence='shared production receipt'))
    results = watches.run('natural-check', items=[item, other])
    assert len(calls) == 1
    assert {r['origin'] for r in results} == {ref, 'COPY-551'}
    assert all(r['last']['status'] == 'pending' for r in watches.owner_rows([item, other]))
    assert watches.run(now=results[0]['at'] + 30, items=[item, other]) == []
    # Another duplicate arriving after execution inherits the receipt immediately.
    third = dict(item, ref='COPY-552')
    watches.sync([third])
    assert watches.owner_rows([third])[-1]['last']['status'] == 'pending'


@pytest.mark.parametrize('schedule', ['hourly; pass after 2026-11-18T15:45:47Z',
                                     'Hourly; original 24h window', 'passes only on 2026-12-01'])
def test_date_keyed_rules_rejected_at_registration_and_close(env, tmp_path, schedule):
    q, cli, *_rest, name = env
    with pytest.raises(ValueError, match='date-keyed'):
        watches.register('clock', command='true', cwd=str(tmp_path), where='her',
                         schedule=schedule, queue='WATCH-FAIL')
    check(tmp_path)
    with watches._lock():
        data = watches._load()
        data['checks']['natural-check']['schedule'] = schedule
        watches._save(data)
    ref = _ticket(q, name)
    assert cli.main(['close', ref, '--worker', 'w1', '--summary', 'fixed', '--no-code',
                     '--watch', 'natural-check']) == 1
    assert q.get(ref)['status'] != 'closed'


def test_explicit_replacement_preserves_audit_and_invalidates_acceptance(env, tmp_path):
    q, *_ = env
    check(tmp_path, dict(status='pass', real_data=True, evidence='old live acceptance'))
    ref = close(env, tmp_path)
    item = q.get(ref)
    watches.run('natural-check', items=[item])
    old = watches._load()['checks']['natural-check']
    kwargs = {k: old[k] for k in ('command', 'cwd', 'where', 'schedule', 'queue', 'every')}
    kwargs['command'] = 'python3 missing-stable-check.py'
    new = watches.register('natural-check', **kwargs, replace=True, reason='move off disposable worktree')
    assert new['revision'] != old['revision']
    bound = watches.sync([item])['bindings'][ref + ':natural-check']
    assert bound['spec']['command'] == kwargs['command']
    assert not bound['first_real_pass'] and not bound['last']
    assert bound['receipt_history'][0]['last']['status'] == 'pass'
    failure = watches.run('natural-check', items=[item])[0]
    assert failure['status'] == 'error' and failure['failure_ref']
    assert watches.owner_rows([item])[0]['last']['status'] == 'error'
    assert q.get(ref)['status'] == 'closed'


def test_missing_command_turns_previously_passing_watch_red(env, tmp_path):
    q, *_ = env
    script = tmp_path / 'monitor.py'
    script.write_text('print(\'{"status":"pass","real_data":true,"evidence":"natural sample"}\')')
    watches.register('file-check', command=shlex.join([sys.executable, str(script)]), cwd=str(tmp_path),
                     where='her', schedule='every minute', every=60, queue='WATCH-FAIL')
    ref = _ticket(q, env[-1])
    assert env[1].main(['close', ref, '--worker', 'w1', '--summary', 'fixed', '--no-code',
                        '--watch', 'file-check']) == 0
    item = q.get(ref)
    assert watches.run('file-check', items=[item])[0]['status'] == 'pass'
    script.unlink()
    result = watches.run('file-check', items=[item])[0]
    assert result['status'] == 'error' and result['failure_ref']
    assert watches.owner_rows([item])[0]['last']['status'] == 'error'


def test_never_run_overdue_flag_reaches_owner_render_and_digest(env, tmp_path, monkeypatch):
    q, _cli, _a, ov, _name = env
    check(tmp_path)
    ref = close(env, tmp_path)
    item = q.get(ref)
    registered = watches._load()['registered_at']['natural-check']
    monkeypatch.setattr(watches.time, 'time', lambda: registered + 119)
    assert not watches.owner_rows([item])[0]['overdue']
    monkeypatch.setattr(watches.time, 'time', lambda: registered + 120)
    assert watches.owner_rows([item])[0]['overdue']
    monkeypatch.setattr(ov.q, 'list_items', lambda *a, **k: [item])
    from watchtower import related
    monkeypatch.setattr(related, 'cached_tickets', lambda: ([], {}))
    view = ov.snapshot()
    assert 'OVERDUE' in ov.render(view)
    assert any('OVERDUE' in w for w in view['warnings'])


def test_replaced_check_overdue_clock_starts_at_its_replacement(env, tmp_path, monkeypatch):
    """Regression for OPS-1099: a replacement must not read as 'never ran' for days."""
    q, *_ = env
    check(tmp_path)
    item = q.get(close(env, tmp_path))
    data = watches._load()
    kwargs = {k: data['checks']['natural-check'][k] for k in ('command', 'cwd', 'where', 'schedule', 'queue', 'every')}
    replaced = data['registered_at']['natural-check'] + 86400
    monkeypatch.setattr(watches.time, 'time', lambda: replaced)
    watches.register('natural-check', **dict(kwargs, schedule='revised bounds'), replace=True, reason='new bounds')
    assert watches.revision_registered_at(watches._load(), 'natural-check') == replaced
    monkeypatch.setattr(watches.time, 'time', lambda: replaced + 119)
    assert not watches.owner_rows([item])[0]['overdue']
    monkeypatch.setattr(watches.time, 'time', lambda: replaced + 120)
    assert watches.owner_rows([item])[0]['overdue']


def test_replacement_cli_requires_reason_and_preserves_execution_authority(env, tmp_path):
    _q, cli, *_ = env
    check(tmp_path)
    args = ['monitor', '--register', 'natural-check', '--cmd', 'true', '--cwd', str(tmp_path),
            '--where', 'her', '--schedule', 'pass on matching natural evidence; hourly',
            '-q', 'WATCH-FAIL', '--replace']
    assert cli.main(args) == 1
    assert cli.main(args + ['--reason', 'stable committed entrypoint']) == 0
    assert watches._load()['revisions']['natural-check'][0]['reason'] == 'stable committed entrypoint'


def _remote_registry(tmp_path, *, last=None):
    spec = dict(name='mac-check', command='touch MUST_NOT_EXECUTE', cwd='/remote/repo',
                where='mac', schedule='hourly permanently', queue='OPS', every=3600,
                revision='remote-v2')
    old = dict(spec, schedule='old schedule', revision='remote-v1')
    return dict(checks={'mac-check': spec}, revisions={'mac-check': [{'spec': old}]},
                registered_at={'mac-check': 1000}, bindings={'G-1:mac-check': dict(
                    spec=dict(spec, origin='G-1'), attached_at='1970-01-01T00:16:40Z',
                    last=last or {}, first_real_pass='')})


def test_remote_source_replaces_historical_specs_and_shares_receipts(env, tmp_path, monkeypatch):
    from types import SimpleNamespace
    remote = _remote_registry(tmp_path, last=dict(status='pending', at=9000, evidence='natural Mac capture'))
    watches.add_source('macbook', '/remote/watches.json')
    calls = []
    def fetch(argv, **kwargs):
        calls.append(argv)
        assert argv[-1] == 'cat -- /remote/watches.json'
        assert kwargs['timeout'] == 5
        return SimpleNamespace(returncode=0, stdout=json.dumps(remote))
    monkeypatch.setattr(watches.subprocess, 'run', fetch)
    monkeypatch.setattr(watches.time, 'time', lambda: 10000)
    snapshot = dict(remote['revisions']['mac-check'][0]['spec'], origin='G-1')
    items = [dict(ref='G-2', project='G', status='closed', closed_at='1970-01-01T00:17:00Z',
                  resolution={'watches': [snapshot]})]
    rows = watches.owner_rows(items, project='G')
    assert {r['ref'] for r in rows} == {'G-1', 'G-2'}
    for row in rows:
        assert row['schedule'] == 'hourly permanently'
        assert row['last']['evidence'] == 'natural Mac capture'
        assert row['source_host'] == 'macbook'
        assert not row['overdue']
    assert watches.owner_rows(items) == rows
    assert len(calls) == 1  # bounded cache across owner reads
    assert not watches._load()['checks'] and not watches._load()['bindings']
    monkeypatch.setattr(watches, '_execute', lambda spec: pytest.fail('remote execution'))
    assert watches.run(items=items) == []
    # A modified issue body cannot borrow remote execution evidence.
    items[0]['resolution']['watches'][0]['command'] = 'other command'
    row = next(r for r in watches.owner_rows(items) if r['ref'] == 'G-2')
    assert row['last']['status'] == 'not-run'


@pytest.mark.parametrize("availability", ["verified", "unrun", "unavailable", "ambiguous"])
def test_close_with_remote_watch_keeps_execution_on_source(env, tmp_path, monkeypatch, availability):
    from types import SimpleNamespace
    q, cli, _a, _ov, name = env
    ref = _ticket(q, name)
    remote = _remote_registry(tmp_path, last=(
        {} if availability == "unrun" else dict(status="pending", at=9000, evidence="source receipt")
    ))
    assert cli.main(["monitor", "--add-source", "macbook", "--registry", "/remote/watches.json",
                     "--source-user", "watchuser"]) == 0
    if availability == "ambiguous":
        watches.add_source("othermac", "/remote/watches.json", user="watchuser")

    original_run = watches.subprocess.run

    def fetch(argv, **kwargs):
        if argv[0] != "ssh":
            return original_run(argv, **kwargs)
        assert argv[-1] == "sudo -n -u watchuser -- cat -- /remote/watches.json"
        return SimpleNamespace(returncode=int(availability == "unavailable"), stdout=json.dumps(remote))

    monkeypatch.setattr(watches.subprocess, "run", fetch)
    monkeypatch.setattr(watches, "_execute", lambda spec: pytest.fail("remote execution"))
    result = cli.main(["close", ref, "--worker", "w1", "--summary", "Verified", "--no-code",
                       "--watch", "mac-check"])
    item = q.get(ref)
    if availability != "verified":
        assert result == 1 and item["status"] != "closed"
        return
    assert result == 0 and item["status"] == "closed"
    assert item["resolution"]["watches"] == [dict(remote["checks"]["mac-check"], origin=ref)]
    row = next(row for row in watches.owner_rows([item]) if row["ref"] == ref)
    assert row["source_host"] == "macbook" and row["last"]["evidence"] == "source receipt"
    assert watches.run(items=[item]) == []
    assert not watches._load()["checks"] and not watches._load()["bindings"]


def test_remote_never_run_overdue_and_source_failure_are_visible(env, tmp_path, monkeypatch):
    from types import SimpleNamespace
    _q, _cli, _a, ov, _name = env
    remote = _remote_registry(tmp_path)
    watches.add_source('macbook', '/remote/watches.json')
    monkeypatch.setattr(watches.time, 'time', lambda: 8200)
    monkeypatch.setattr(watches.subprocess, 'run', lambda *a, **k: SimpleNamespace(
        returncode=0, stdout=json.dumps(remote)))
    row = watches.owner_rows([])[0]
    assert row['overdue'] and 'OVERDUE' in row['warning']
    monkeypatch.setattr(watches.time, 'time', lambda: 8261)
    monkeypatch.setattr(watches.subprocess, 'run', lambda *a, **k: SimpleNamespace(returncode=255))
    view = ov.build([])
    assert view['watch_source_warnings']
    assert 'OVERDUE' in ov.render(view) and 'unavailable' in ov.render(view)
    assert 'cached metadata may be stale' in view['watched'][0]['warning']


def test_failed_source_without_cache_reaches_digest_and_local_overdue(env, tmp_path, monkeypatch):
    from types import SimpleNamespace
    q, _cli, _a, ov, _name = env
    check(tmp_path)
    ref = close(env, tmp_path)
    item = q.get(ref)
    registered = watches._load()['registered_at']['natural-check']
    watches.add_source('macbook', '/remote/watches.json')
    monkeypatch.setattr(watches.time, 'time', lambda: registered + 120)
    monkeypatch.setattr(watches.subprocess, 'run', lambda *a, **k: SimpleNamespace(returncode=255))
    monkeypatch.setattr(ov.q, 'list_items', lambda **k: [item])
    from watchtower import related
    monkeypatch.setattr(related, 'cached_tickets', lambda: ([], {}))
    view = ov.snapshot()
    assert any('Watch source macbook unavailable' in w for w in view['warnings'])
    assert view['watched'][0]['overdue']


def test_existing_empty_duplicate_uses_latest_identical_revision(env, tmp_path):
    q, *_ = env
    check(tmp_path)
    ref = close(env, tmp_path)
    item = q.get(ref)
    watches.run('natural-check', items=[item])
    with watches._lock():
        data = watches._load()
        original = data['bindings'][ref + ':natural-check']
        data['bindings']['COPY-2:natural-check'] = dict(original, spec=dict(original['spec'], origin='COPY-2'), last={})
        watches._save(data)
    rows = watches.owner_rows([])
    assert len(rows) == 2
    assert all(r['last']['status'] == 'pending' for r in rows)


@pytest.mark.parametrize('host,path', [('-oProxyCommand=oops', '/x'), ('mac;cmd', '/x'), ('mac', 'relative')])
def test_source_registration_rejects_unsafe_arguments(env, host, path):
    with pytest.raises(ValueError):
        watches.add_source(host, path)


def test_forged_local_snapshot_cannot_borrow_receipt_by_revision_alone(env, tmp_path):
    q, *_ = env
    check(tmp_path, dict(status='pass', real_data=True, evidence='real local event'))
    ref = close(env, tmp_path)
    item = q.get(ref)
    watches.run('natural-check', items=[item])
    forged = dict(item, ref='FORGED-1', resolution={'watches': [dict(
        item['resolution']['watches'][0], command='not the authorized check')]})
    row = watches.owner_rows([forged])[0]
    assert row['ref'] == 'FORGED-1' and row['last']['status'] == 'not-run'


def test_source_cli_and_nonobject_registry_error(env, tmp_path, monkeypatch):
    from types import SimpleNamespace
    cli = env[1]
    assert cli.main(['monitor', '--add-source', 'macbook', '--registry', '/remote/watch.json']) == 0
    monkeypatch.setattr(watches.subprocess, 'run', lambda *a, **k: SimpleNamespace(returncode=0, stdout='[]'))
    warnings = []
    assert watches.owner_rows([], source_warnings=warnings) == []
    assert warnings and 'invalid watch registry' in warnings[0]


def test_stale_remote_pass_cannot_silently_clear_owner_attention(env, tmp_path, monkeypatch):
    from types import SimpleNamespace
    remote = _remote_registry(tmp_path, last=dict(status='pass', real_data=True, at=1000, evidence='natural evidence'))
    remote['bindings']['G-1:mac-check']['first_real_pass'] = '1970-01-01T00:16:40Z'
    watches.add_source('macbook', '/remote/watches.json')
    monkeypatch.setattr(watches.time, 'time', lambda: 2000)
    monkeypatch.setattr(watches.subprocess, 'run', lambda *a, **k: SimpleNamespace(
        returncode=0, stdout=json.dumps(remote)))
    assert watches.owner_rows([]) == []
    monkeypatch.setattr(watches.time, 'time', lambda: 2061)
    monkeypatch.setattr(watches.subprocess, 'run', lambda *a, **k: SimpleNamespace(returncode=255))
    row = watches.owner_rows([])[0]
    assert row['last']['status'] == 'pass' and 'stale' in row['warning']


def test_identically_executing_watches_run_once_and_file_one_ticket(env, tmp_path, monkeypatch):
    """WT-120: six startup watches with one command each re-filed one stale sample."""
    q, cli, *_ = env
    receipt = check(tmp_path, dict(status="fail", real_data=True, evidence="sample WT-116 took 146s"))
    spec = watches._load()["checks"]["natural-check"]
    watches.register("renamed-check", command=spec["command"], cwd=spec["cwd"], where=spec["where"],
                     schedule="another worker's wording", every=spec["every"], queue=spec["queue"])
    ref = close(env, tmp_path)
    other = _ticket(q, env[4])
    assert cli.main(["close", other, "--worker", "w1", "--summary", "Verified; watching", "--no-code",
                     "--caveat", "Natural behavior remains unverified", "--watch", "renamed-check"]) == 0
    items = [q.get(ref), q.get(other)]
    calls = []
    real = watches._execute
    monkeypatch.setattr(watches, "_execute", lambda s: calls.append(s["name"]) or real(s))
    results = watches.run(items=items, limit=1000)
    assert len(calls) == 1
    assert {(r["origin"], r["check"]) for r in results} == {(ref, "natural-check"), (other, "renamed-check")}
    failure = {r["failure_ref"] for r in results}
    assert len(failure) == 1
    note = q.get(failure.pop())["note"]
    assert "Check: natural-check, renamed-check" in note and ref in note and other in note
    # A named manual run executes the shared check and updates every binding.
    receipt.write_text(json.dumps(dict(status="pending", real_data=True, evidence="healthy")))
    results = watches.run("renamed-check", items=items)
    assert len(calls) == 2 and {r["origin"] for r in results} == {ref, other}
    assert {r["status"] for r in results} == {"pending"}


@pytest.mark.parametrize("legacy_alert", ["", "generic", "coverage"])
def test_hosted_ci_incidents_share_alerts_across_repair_pins(env, tmp_path, legacy_alert):
    from watchtower import related

    q, cli, *_ = env
    evidence = dict(url="https://github.com/amirfish1/BYM-Finie/actions/runs/47331347667",
                    sha="85cae8f594588de17856a412300b92be9f577306", attempt=1,
                    conclusion="failure", checks={
                        "serial-tests": "failure", "unit-tests": "failure", "test": "failure",
                        "BookYourMat typecheck": "success", "BookYourMat full tsc (incl. tests)": "success",
                        "lint": "success", "build": "success",
                        "BookYourMat e2e smoke (booking flows)": "success",
                        "BookYourMat security retest (real credential retirement)": "success",
                    })
    watches_by_pin = {
        "bymops-4163-hosted-next-ci": "8797a0510b784c3b36a8dbfb5e24e272c4bbf2a4",
        "bymops-4059-hosted-next-ci": "e92cbecbcb2c3ec038e9495ac1f0804096a5aa31",
    }
    origins, receipts = {}, {}
    for name, pin in watches_by_pin.items():
        receipt = receipts[name] = tmp_path / f"{pin}.json"
        receipt.write_text(json.dumps(dict(status="fail", real_data=True, evidence=evidence)))
        command = shlex.join([sys.executable, "-c", "from pathlib import Path; import sys; "
                              "print(Path(sys.argv[1]).read_text())", str(receipt)])
        watches.register(name, command=command, cwd=str(tmp_path), where="test host",
                         schedule="every minute", queue="WATCH-FAIL", every=60)
        ref = origins[name] = _ticket(q, env[4])
        assert cli.main(["close", ref, "--worker", "w1", "--no-code", "--summary", "Watching",
                         "--watch", name]) == 0

    first_name, other_name = watches_by_pin

    def alerts():
        return q.list_items(project="WATCH-FAIL")

    def run(name=""):
        return {r["check"]: r for r in watches.run(
            name, items=[*(q.get(ref) for ref in origins.values()), *alerts()], limit=None)}

    if legacy_alert:
        old = q.enqueue(project="WATCH-FAIL", source="wt-watch", title="Existing hosted CI alert",
                        dedupe_key=("watch-ci:old-scope" if legacy_alert == "coverage" else
                                    f"watch:{origins[first_name]}:{first_name}:0"),
                        note=f"Command: old check\nEvidence: {evidence}{watches._FAILURE_FOOTER}")
        assert q.close(old["ref"], resolution="Already investigated")

    # The cohorts execute in separate scheduler calls. Each keeps its own
    # failure receipt and the incident records both contributions exactly once.
    first = run(first_name)[first_name]
    incident = first["failure_ref"]
    if legacy_alert:
        assert incident == old["ref"]
    assert run(other_name)[other_name]["failure_ref"] == incident
    assert run(first_name)[first_name]["failure_ref"] == incident
    assert run(other_name)[other_name]["failure_ref"] == incident
    assert [ticket["ref"] for ticket in alerts()] == [incident]
    saved = q.get(incident)
    assert related.links(saved) == []
    assert saved.get("depth", "quick") == "quick"
    assert {event["text"] for event in saved["history"]
            if event.get("text", "").startswith("Hosted CI watch observations: ")} == {
                f"Hosted CI watch observations: {name} ({ref})" for name, ref in origins.items()
            }
    assert sum(event.get("text", "").startswith("Hosted CI watch observations: ")
               for event in saved["history"]) == 2
    for name, ref in origins.items():
        last = watches._load()["bindings"][f"{ref}:{name}"]["last"]
        assert last["real_data"] is True and last["evidence"] == evidence
        assert last["failure_ref"] == incident

    # A different report shares the investigation, even after closure.
    def report(value):
        receipts[first_name].write_text(json.dumps(dict(status="fail", real_data=True, evidence=value)))
        return run(first_name)[first_name]["failure_ref"]

    retry = report(dict(evidence, attempt=2))
    narrower = report(dict(evidence, checks={"unit-tests": "failure"}))
    assert retry != incident == narrower
    cloud = dict(url=evidence["url"], attempt=1, cloud_job="failure",
                 cloud_unit_tests="failure", test_jobs={"test": "failure"})
    assert report(cloud) == incident
    assert watches._load()["bindings"][f"{origins[first_name]}:{first_name}"]["last"]["evidence"] == cloud
    assert run(other_name)[other_name]["failure_ref"] == incident
    if not legacy_alert:
        assert q.close(incident, resolution="Investigated")
    assert report(cloud) == incident
    assert len(alerts()) == 2

    # An unusable receipt falls back to the watch's own failure episode.
    receipts[first_name].write_text(json.dumps(dict(status="fail", real_data=False, evidence=evidence)))
    assert run(first_name)[first_name]["failure_ref"] not in {incident, retry, narrower}
    assert report(evidence) == incident


def test_full_ci_watch_confirms_only_the_repair_with_a_matching_fingerprint(env, tmp_path):
    from watchtower import related

    q, cli, _, _, project = env
    typecheck = "BookYourMat typecheck"
    full_tsc = "BookYourMat full tsc (incl. tests)"
    smoke = "BookYourMat e2e smoke (booking flows)"
    diagnostic = "notification-log/route.ts TS2322 Receipt return type"
    url = "https://github.com/amirfish1/BYM-Finie/actions/runs/"
    current = dict(url=url + "48144913410", attempt=1, conclusion="failure",
                   checks={typecheck: "failure", full_tsc: "failure", "unit-tests": "success", smoke: "success"})
    receipt = check(tmp_path, dict(status="fail", real_data=True, evidence=current))

    def repair(run, job, fingerprint):
        prior = dict(current, url=url + run, checks=dict.fromkeys(current["checks"], "success"))
        prior["checks"][job] = "failure"
        prior["failure_fingerprints"] = {job: [fingerprint]}
        item = q.enqueue(project=project, source="wt-watch",
                         note=f"Command: CI\nEvidence: {prior}{watches._FAILURE_FOOTER}")
        assert q.claim_by_ref(item["ref"], "w1")
        assert cli.main(["close", item["ref"], "--worker", "w1", "--no-code", "--summary", "Repaired CI",
                         "--watch", "natural-check"]) == 0
        return q.get(item["ref"])

    unit_fix = repair("47519818858", "unit-tests", "Becky history SQL mock HTTP 500")
    smoke_fix = repair("47985468435", smoke, "Next server exceeded memory")
    other_typecheck = repair("48000000001", typecheck, "memberships.ts TS2322 Member return type")
    matching_fix = repair("48000000002", typecheck, diagnostic)
    same_attempt = repair("48144913410", typecheck, diagnostic)
    origins = [unit_fix, smoke_fix, other_typecheck, matching_fix, same_attempt]

    def run(items):
        results = watches.run("natural-check", items=items)
        assert {result["origin"] for result in results} == {item["ref"] for item in origins}
        [ref] = {result["failure_ref"] for result in results}
        return q.get(ref)

    incident = run(origins)
    assert related.links(incident) == []
    assert incident.get("depth", "quick") == "quick"
    assert all(item["ref"] in next(event["text"] for event in incident["history"]
                                   if event.get("text", "").startswith("Hosted CI watch observations: "))
               for item in origins)
    # Includes a stale fingerprint for a now-passing job and a real repeat from
    # a repair which subsequently fell out of the ticket inventory.
    enriched = dict(current, failure_fingerprints={typecheck: [diagnostic],
                                                   smoke: ["Next server exceeded memory"]})
    receipt.write_text(json.dumps(dict(status="fail", real_data=False, evidence=enriched)))
    assert related.links(run(origins)) == []
    receipt.write_text(json.dumps(dict(status="fail", real_data=True, evidence=enriched)))
    repeated = run([item for item in origins if item != matching_fix])
    assert repeated["ref"] == incident["ref"]
    [link] = related.links(repeated)
    assert link["ref"] == matching_fix["ref"]
    assert diagnostic in link["evidence"] and url + "48000000002" in link["evidence"]
    assert repeated["depth"] == "deep"


def test_hosted_ci_key_uses_repository_run_attempt_across_scopes():
    evidence = dict(url="https://github.com/owner/repo/actions/runs/123", attempt=1,
                    conclusion="failure", checks={"test": "failure", "lint": "success"})
    key = watches._hosted_ci_key(evidence)
    assert key
    assert watches._hosted_ci_key(dict(evidence, url=evidence["url"].replace("owner/repo", "Owner/Repo"),
                                      checks={"lint": None, "test": "failure"})) == key
    for changed in (dict(url=evidence["url"].replace("owner/repo", "owner/other")),
                    dict(url=evidence["url"].replace("/123", "/124")), dict(attempt=2)):
        assert watches._hosted_ci_key(dict(evidence, **changed)) not in ("", key)
    assert watches._hosted_ci_key(dict(url=evidence["url"], attempt=1, cloud_job="failure",
                                      cloud_unit_tests="failure", test_jobs=evidence["checks"])) == key
    assert not watches._hosted_ci_key(dict(evidence, attempt=True))
    assert not watches._hosted_ci_key(dict(evidence, checks={}))


def test_scheduled_pass_runs_every_due_check_not_one_per_tick(
    env, tmp_path, monkeypatch, isolated_watch_scheduler,
):
    """Regression for OPS-1087: one check per daemon tick starved 15-minute watches."""
    q, cli, _a, _ov, name = env
    names = [f"due-check-{n}" for n in range(6)]
    for n, check_name in enumerate(names):
        receipt = tmp_path / f"receipt{n}.json"
        receipt.write_text(json.dumps({"status": "pending", "evidence": f"check {n} saw nothing yet"}))
        command = shlex.join([sys.executable, "-c",
                              f"from pathlib import Path; print(Path('receipt{n}.json').read_text())"])
        watches.register(check_name, command=command, cwd=str(tmp_path), where="test host",
                         schedule="daemon every minute", every=60, queue="WATCH-FAIL")
    ref = _ticket(q, name)
    assert cli.main(["close", ref, "--worker", "w1", "--summary", "watching", "--no-code",
                     *[arg for check_name in names for arg in ("--watch", check_name)]]) == 0
    # The daemon's GitHub list cache owns live inventory; this test owns scheduling.
    monkeypatch.setattr(watches, "inventory", lambda: ([q.get(ref)], []))
    isolated_watch_scheduler()
    watches._runner.join(timeout=60)
    assert not watches._runner.is_alive()
    receipts = {b["spec"]["name"]: b.get("last", {}) for b in watches._load()["bindings"].values()}
    assert {n for n, last in receipts.items() if last.get("status") == "pending"} == set(names)
    assert q.get(ref)["status"] == "closed"


def test_one_command_described_differently_runs_once_and_files_one_ticket(env, tmp_path):
    """Regression for WT-221: one failed release filed OPS-2531, OPS-2532 and OPS-2534."""
    q, cli, _a, _ov, _name = env
    runs, receipt = tmp_path / "runs.txt", tmp_path / "receipt.json"
    runs.touch()
    script = (f"from pathlib import Path; p = Path({str(runs)!r}); p.write_text(p.read_text() + 'x'); "
              f"print(Path({str(receipt)!r}).read_text())")

    def report(status, evidence):
        runs.write_text("")
        receipt.write_text(json.dumps(dict(status=status, real_data=True, evidence=evidence)))

    report("pending", "No post-repair unit run")
    described = {
        "ops675": ("hermes-gcp; systemd properties and GitHub release ancestry", 900),
        "ops978": ("hermes-gcp", 900),
        "ops1108": ("hermes-gcp; systemd properties and GitHub GET release/ancestry", 900),
        "ops1126": ("hermes-gcp", 3600),
    }
    origins = []
    for check, (where, every) in described.items():
        watches.register(check, command=shlex.join([sys.executable, "-c", script]), cwd=str(tmp_path),
                         where=where, schedule=f"every {every} s", every=every, queue="WATCH-FAIL")
        origins.append(_ticket(q, f"origin-{check}"))
        # The last origin carries every watch, as tickets closed with several do.
        attached = list(described) if check == "ops1126" else [check]
        assert cli.main(["close", origins[-1], "--worker", "w1", "--no-code", "--summary", "Watching",
                         *[arg for name in attached for arg in ("--watch", name)]]) == 0

    def run(now):
        return watches.run(items=[q.get(r) for r in origins] + q.list_items(project="WATCH-FAIL"),
                           now=now, limit=None)

    report("fail", dict(reason="A fresh daily release run failed", invocation_id="6a702621"))
    start = time.time() + 10_000
    assert {row["check"] for row in run(start)} == set(described)
    assert runs.read_text() == "x"
    [alert] = q.list_items(project="WATCH-FAIL")
    lines = q.get(alert["ref"])["note"].splitlines()
    assert set(lines[1].removeprefix("Check: ").split(", ")) == set(described)
    listed = lines[0].removeprefix("Originals: ").split(", ")
    assert sorted(listed) == sorted(origins)

    # The shared check keeps the shortest interval and the same ticket.
    runs.write_text("")
    assert run(start + 600) == []
    run(start + 901)
    assert runs.read_text() == "x"
    assert [i["ref"] for i in q.list_items(project="WATCH-FAIL")] == [alert["ref"]]
    assert {b["failure_ref"] for b in watches._load()["bindings"].values()} == {alert["ref"]}


def test_drain_runs_most_overdue_first_in_chunks_and_still_runs_every_due_check(env, tmp_path, monkeypatch):
    """Regression for OPS-1958: a 60 s check waited behind a ~150-check barrier batch."""
    q, cli, _a, _ov, name = env
    order = tmp_path / "order.txt"
    names = {f"hourly-{n}": 3600 for n in range(4)} | {"every-minute": 60}
    for check_name, every in names.items():
        script = (f"from pathlib import Path; p = Path({str(order)!r}); "
                  f"p.write_text((p.read_text() if p.exists() else '') + {check_name!r} + '\\n'); "
                  "print('{\"status\": \"pending\", \"evidence\": \"nothing yet\"}')")
        watches.register(check_name, command=shlex.join([sys.executable, "-c", script]), cwd=str(tmp_path),
                         where="test host", schedule="test", every=every, queue="WATCH-FAIL")
    ref = _ticket(q, name)
    assert cli.main(["close", ref, "--worker", "w1", "--summary", "watching", "--no-code",
                     *[arg for check_name in names for arg in ("--watch", check_name)]]) == 0
    now = 2_000_000_000.0
    data = watches.sync([q.get(ref)])
    for bound in data["bindings"].values():
        # Hourly checks are 2 intervals late; the minute check is 5 intervals late.
        bound["last"] = dict(status="pending", real_data=False, evidence="old",
                             at=now - 2 * bound["spec"]["every"] if bound["spec"]["every"] == 3600 else now - 300)
    watches._save(data)
    order.unlink(missing_ok=True)  # close itself may run each attached watch once
    clock = iter(range(int(now), int(now) + 100_000, 100))  # each reading is 100 s later
    monkeypatch.setattr(watches, "time", SimpleNamespace(time=lambda: next(clock), monotonic=time.monotonic))
    watches.run(items=[q.get(ref)], limit=None, workers=1)
    ran = order.read_text().split()
    assert ran[0] == "every-minute"
    # It comes due again between chunks instead of waiting for the whole drain.
    assert ran.count("every-minute") >= 2
    assert set(ran) == set(names)


def test_a_ticket_closed_during_a_long_drain_gets_its_check_run_in_that_drain(env, tmp_path, monkeypatch):
    """Regression for OPS-2310: a drain that never emptied kept its first view of ticket statuses."""
    q, cli, _a, _ov, name = env
    refs = {}

    def close(check_name):
        assert cli.main(["close", refs[check_name], "--worker", "w1", "--summary", "watching",
                         "--no-code", "--watch", check_name]) == 0

    for check_name in ("busy", "closed-mid-drain"):
        watches.register(check_name, command=check_name, cwd=str(tmp_path), where="test host",
                         schedule="test", every=60, queue="WATCH-FAIL")
        refs[check_name] = _ticket(q, name)
        if check_name == "busy":
            close("busy")
    clock = iter(range(2_000_000_000, 2_100_000_000, 100))  # "busy" is due again at every look
    monkeypatch.setattr(watches, "time", SimpleNamespace(
        time=lambda: next(clock), monotonic=lambda: next(clock)))
    monkeypatch.setattr(watches, "inventory", lambda: ([q.get(ref) for ref in refs.values()], []))
    monkeypatch.setattr(watches, "_pair_ci_tickets", lambda q, items: None)
    ran = []

    class StopDrain(Exception):
        pass

    def execute(due, workers, batch_at):
        for row in due:
            ran.append(row[2]["name"])
            yield row, dict(status="pending", real_data=False, evidence="nothing yet")
        if len(ran) == 2:
            close("closed-mid-drain")
        if "closed-mid-drain" in ran or len(ran) >= 10:
            raise StopDrain

    monkeypatch.setattr(watches, "_execute_all", execute)
    with pytest.raises(StopDrain):
        watches.run(limit=None, workers=0)  # one check per chunk
    assert "closed-mid-drain" in ran


def test_runner_timeouts_log_batch_and_host_samples_without_changing_alerts(env, tmp_path, monkeypatch):
    q, cli, _a, _ov, name = env
    names = ["timed-out-one", "timed-out-two", "healthy"]
    for check_name in names:
        watches.register(check_name, command=f"printf {check_name}", cwd=str(tmp_path),
                         where="test host", schedule="every minute", every=60,
                         queue="WATCH-FAIL")
    ref = _ticket(q, name)
    assert cli.main(["close", ref, "--worker", "w1", "--summary", "watching", "--no-code",
                     *[arg for check_name in names for arg in ("--watch", check_name)]]) == 0
    timed_out = "check exceeded 30 seconds"
    monkeypatch.setattr(watches, "_execute", lambda spec: (
        dict(status="pass", real_data=True, evidence="healthy") if spec["name"] == "healthy"
        else dict(status="error", real_data=False, evidence=timed_out)))
    monkeypatch.setattr(watches.os, "getloadavg", lambda: (12.12, 13.0, 7.0))
    monkeypatch.setattr(watches.os, "cpu_count", lambda: 10)
    original_log = q._log
    events = []

    def log(verb, detail, queue=""):
        if verb == "WATCH_TIMEOUT":
            events.append(json.loads(detail))
        return original_log(verb, detail, queue)

    monkeypatch.setattr(q, "_log", log)
    first = watches.run(now=1174, items=[q.get(ref)], workers=2, limit=None)
    assert not any(row.get("failure_ref") for row in first)
    assert {event["check"] for event in events} == set(names[:2])
    events.clear()
    results = watches.run(now=1234, items=[q.get(ref)], workers=2, limit=None)

    assert {row["status"] for row in results} == {"pass", "error"}
    errors = [row for row in results if row["status"] == "error"]
    assert len(errors) == 2
    assert all(row["evidence"] == timed_out and q.get(row["failure_ref"])["status"] == "open"
               for row in errors)
    assert {event["check"] for event in events} == set(names[:2])
    for event in events:
        assert event["batch_at"] == 1234 and event["batch_due"] == 3
        assert event["workers"] == 2 and event["logical_cpus"] == 10
        assert event["started"]["at"] <= event["ended"]["at"]
        assert event["started"]["load_1m"] == event["ended"]["load_1m"] == 12.12


TIMED_OUT = dict(status="error", real_data=False, evidence="check exceeded 30 seconds")


@pytest.fixture
def hourly(env, tmp_path, monkeypatch):
    """Run an hourly check at a given second with a given result."""
    q, cli, _a, _ov, name = env
    watches.register("hourly", command="fixture", cwd=str(tmp_path), where="test host",
                     schedule="hourly", every=3600, queue="WATCH-FAIL")
    ref = _ticket(q, name)
    assert cli.main(["close", ref, "--worker", "w1", "--summary", "watching", "--no-code",
                     "--watch", "hourly"]) == 0
    items = [q.get(ref)]
    monkeypatch.setattr(watches.os, "cpu_count", lambda: 16)

    def run(at, result, load=1.0):
        monkeypatch.setattr(watches.os, "getloadavg", lambda: (load, load, load))
        monkeypatch.setattr(watches, "_execute", lambda spec: dict(result))
        return watches.run(now=1_000_000 + at, items=items, limit=None)

    return q, run


def test_one_timeout_is_retried_soon_and_files_nothing_if_healthy(hourly):
    q, run = hourly
    healthy = dict(status="pass", real_data=True, evidence="fine")
    run(0, healthy)
    first, = run(3600, TIMED_OUT)
    assert first["status"] == "error" and first["evidence"] == TIMED_OUT["evidence"]
    assert run(3600 + 299, healthy) == []
    assert run(3600 + 300, healthy)[0]["status"] == "pass"
    # Healthy again: normal cadence, and the next lone timeout is a first one.
    assert run(3600 + 600, TIMED_OUT) == []
    assert "failure_ref" not in run(7500, TIMED_OUT)[0]
    assert q.list_items(project="WATCH-FAIL") == []


def test_a_check_that_keeps_timing_out_files_one_ticket(hourly):
    q, run = hourly
    run(0, TIMED_OUT)
    ref = run(300, TIMED_OUT)[0]["failure_ref"]
    assert run(600, TIMED_OUT) == []  # filed: back to the normal cadence
    assert run(3900, TIMED_OUT)[0]["failure_ref"] == ref
    assert [item["ref"] for item in q.list_items(project="WATCH-FAIL")] == [ref]


def test_timeouts_on_an_overloaded_host_are_retried_until_it_recovers(hourly):
    q, run = hourly
    healthy = dict(status="pass", real_data=True, evidence="fine")
    for at in range(0, 3600, 300):
        result, = run(at, TIMED_OUT, load=80.0)
        assert result["overloaded"] and result["retry_timeout"] and "failure_ref" not in result
    assert run(3600, healthy)[0]["status"] == "pass"
    assert q.list_items(project="WATCH-FAIL") == []


def test_a_timeout_after_the_overload_ends_files(hourly):
    _q, run = hourly
    run(0, TIMED_OUT, load=80.0)
    assert "failure_ref" not in run(300, TIMED_OUT, load=80.0)[0]
    assert run(600, TIMED_OUT)[0]["failure_ref"]


def test_endless_overload_does_not_hide_a_hanging_check(hourly):
    q, run = hourly
    cap = watches.OVERLOAD_RETRY_MAX_S
    for at in range(0, cap, 300):
        assert "failure_ref" not in run(at, TIMED_OUT, load=80.0)[0]
    ref = run(cap, TIMED_OUT, load=80.0)[0]["failure_ref"]
    assert run(cap + 300, TIMED_OUT, load=80.0) == []  # filed: normal cadence
    assert run(cap + 3600, TIMED_OUT, load=80.0)[0]["failure_ref"] == ref
    assert [item["ref"] for item in q.list_items(project="WATCH-FAIL")] == [ref]


def test_a_failure_on_an_overloaded_host_files_at_once(hourly):
    _q, run = hourly
    failed = dict(status="fail", real_data=True, evidence="record 7 is wrong")
    assert run(0, failed, load=80.0)[0]["failure_ref"]


def test_a_failure_files_at_once_even_after_a_timeout(hourly):
    q, run = hourly
    failed = dict(status="fail", real_data=True, evidence="record 7 is wrong")
    ref = run(0, failed)[0]["failure_ref"]
    # A lone timeout on an already red check neither re-alerts nor clears it.
    assert q.close(ref, resolution="handled")["status"] == "closed"
    assert "failure_ref" not in run(3600, TIMED_OUT)[0]
    assert run(3900, failed)[0]["failure_ref"] == ref
    assert len(q.list_items(project="WATCH-FAIL")) == 1


def test_a_checks_own_subprocess_timeout_is_a_timeout_not_a_broken_check(tmp_path):
    def run(code):
        return watches._execute(dict(command=f"{sys.executable} -c '{code}'", cwd=str(tmp_path)))

    slow = run('import subprocess; subprocess.run(["sleep", "9"], timeout=0.1)')
    assert slow["status"] == "error" and watches._timed_out(slow)
    assert "sleep" in slow["evidence"]
    # A check that broke for another reason still files at once.
    for code in ('raise SystemExit("cannot read the log")', 'raise RuntimeError("TimeoutExpired")'):
        broken = run(code)
        assert broken["status"] == "error" and not watches._timed_out(broken)


def test_runner_timeout_does_not_wait_for_detached_output_writers(monkeypatch, tmp_path):
    class Process:
        pid = 42
        stdout = io.StringIO()
        stderr = io.StringIO()

        def communicate(self, timeout=None):
            if timeout is None:
                pytest.fail("the killed check may still have a detached writer holding the pipe")
            raise watches.subprocess.TimeoutExpired("fixture", timeout)

        def wait(self, timeout):
            assert 0 < timeout <= 1

    proc = Process()
    killed = []
    monkeypatch.setattr(watches.subprocess, "Popen", lambda *a, **kw: proc)
    monkeypatch.setattr(watches.os, "killpg", lambda pid, sig: killed.append((pid, sig)))

    result = watches._execute(dict(command="fixture", cwd=str(tmp_path)))

    assert result["status"] == "error" and result["evidence"] == "check exceeded 30 seconds"
    assert killed == [(42, watches.signal.SIGKILL)]
    assert proc.stdout.closed and proc.stderr.closed


def test_timeout_telemetry_watch_requires_distinct_checks_from_one_new_batch(tmp_path):
    script = Path(__file__).resolve().parents[1] / "scripts/watch-timeout-telemetry.py"
    check = run_path(str(script))["check"]
    log = tmp_path / "activity.log"

    def event(name, batch):
        sample = dict(at=batch, load_1m=10.5)
        return "2026-11-30 18:00:00 UTC  reconciler      WATCH_TIMEOUT " + json.dumps(dict(
            check=name, batch_at=batch, logical_cpus=8, started=sample, ended=sample,
        )) + " [sid:test]\n"

    log.write_text(event("a", 1000) + event("b", 1000) + event("a", 2000) + event("a", 2000))
    assert check(log, 1500)["status"] == "pending"
    with log.open("a") as stream:
        stream.write(event("c", 2000))
    result = check(log, 1500)
    assert result["status"] == "pass" and result["real_data"]
    assert "2 distinct runner timeouts" in result["evidence"]


def test_red_watch_on_its_own_closed_failure_ticket_does_not_abort_the_pass(env, tmp_path):
    """Regression for OPS-1087: linking a failure ticket to itself raised mid-drain."""
    q, cli, _a, _ov, _name = env
    check(tmp_path, {"status": "fail", "real_data": True, "evidence": "same diagnostic"})
    ref = close(env, tmp_path)
    failure = watches.run("natural-check", items=[q.get(ref)])[0]["failure_ref"]
    assert cli.main(["close", failure, "--worker", "w1", "--summary", "Investigated; watching", "--no-code",
                     "--watch", "natural-check"]) == 0
    again = watches.run("natural-check", items=[q.get(ref), q.get(failure)])
    assert {row["failure_ref"] for row in again} == {failure}


def test_receipt_may_be_one_pretty_printed_object(tmp_path):
    """OPS-1808: `jq` without -c ends on "}", which is not a broken check."""
    (tmp_path / "receipt.json").write_text(
        '{\n  "status": "pending",\n  "real_data": false,\n  "evidence": "waiting"\n}\n')
    result = watches._execute(dict(command="cat receipt.json", cwd=str(tmp_path)))
    assert result == dict(status="pending", real_data=False, evidence="waiting")


def test_verifier_gets_pending_watch_before_scheduler_binding(env, tmp_path):
    from watchtower import stages

    q, cli, _, _, name = env
    check(tmp_path)
    ref = q.enqueue(project=name, note="Confirm next natural event", source="test",
                    gates=["verify"])["ref"]
    q.claim_by_ref(ref, "w1")
    assert cli.main(["close", ref, "--worker", "w1", "--summary", "Prepared check",
                     "--no-code", "--caveat", "No natural event yet", "--watch", "natural-check"]) == 0
    item = q.get(ref)
    assert item["status"] == "in_review"
    goal = stages._goal(item, "verifier", token="", respawn=False, note="")
    assert "Confirm next natural event" in goal and "No natural event yet" in goal
    assert "natural-check" in goal and str(tmp_path) in goal
    assert "pending" in goal and "--fail" in goal and "--pass" in goal
    assert "WT-87" not in cli._verifier_goal(dict(item, resolution={}))
    watches.sync([item])
    assert not watches._load()["bindings"]


def test_registry_is_written_compactly(tmp_path, monkeypatch):
    """WT-196: indent= skips the C encoder; saving ~10 MB per receipt took 10% of a core."""
    monkeypatch.setattr(watches, "_path", lambda: tmp_path / "watches.json")
    data = {"checks": {"a": {"name": "a", "every": 60}}, "bindings": {}}
    watches._save(data)
    assert watches._path().read_text() == '{"checks":{"a":{"name":"a","every":60}},"bindings":{}}\n'
    assert watches._load() == data


def test_receipts_finishing_together_share_one_registry_write(env, tmp_path, monkeypatch):
    """WT-196: rewriting the whole registry per receipt was the daemon's top CPU cost."""
    q, cli, _a, _ov, name = env
    names = [f"check-{n}" for n in range(3)]
    for check_name in names:
        body = json.dumps(dict(status="pass", real_data=True, evidence=check_name))
        watches.register(check_name, command=shlex.join([sys.executable, "-c", f"print({body!r})"]),
                         cwd=str(tmp_path), where="test host", schedule="test", every=60, queue="WATCH-FAIL")
    ref = _ticket(q, name)
    assert cli.main(["close", ref, "--worker", "w1", "--summary", "watching", "--no-code",
                     *[arg for check_name in names for arg in ("--watch", check_name)]]) == 0
    items = [q.get(ref)]
    watches.sync(items)
    saves = []
    save = watches._save
    monkeypatch.setattr(watches, "_save", lambda data: saves.append(1) or save(data))
    later = time.time() + 3600
    results = watches.run(items=items, now=later, limit=3, workers=2)
    assert sorted(r["check"] for r in results) == names
    assert len(saves) == 2  # sync, then all three receipts
    assert all(b["last"]["at"] == later and b["first_real_pass"]
               for b in watches._load()["bindings"].values())


def test_receipts_already_collected_survive_a_later_recording_error(env, tmp_path, monkeypatch):
    q, cli, _a, _ov, name = env
    for check_name in ("one", "two"):
        watches.register(check_name, command=shlex.join([
            sys.executable, "-c", f"print({json.dumps(dict(status='pending', evidence=check_name))!r})"]),
            cwd=str(tmp_path), where="test host", schedule="test", every=60, queue="WATCH-FAIL")
    ref = _ticket(q, name)
    assert cli.main(["close", ref, "--worker", "w1", "--summary", "watching", "--no-code",
                     "--watch", "one", "--watch", "two"]) == 0
    items = [q.get(ref)]
    watches.sync(items)
    record, calls = watches._record, []

    def fail_second(*args):
        calls.append(1)
        if len(calls) == 2:
            raise RuntimeError("filing failed")
        record(*args)

    monkeypatch.setattr(watches, "_record", fail_second)
    later = time.time() + 3600
    with pytest.raises(RuntimeError):
        watches.run(items=items, now=later, limit=2, workers=1)
    assert [b["last"].get("at") for b in watches._load()["bindings"].values()].count(later) == 1
