"""`wt queue archive|unarchive|ls` (WT-8): refusal with live tickets, hiding
from status / models migrate, history kept."""
import argparse
import json

import pytest

import watchtower.cli as cli
import watchtower.config as config
import watchtower.health as health
import watchtower.models_migrate as mm


@pytest.fixture
def env(tmp_path, monkeypatch):
    monkeypatch.setattr(config, "CONFIG_FILE", tmp_path / "queue-config.json")
    monkeypatch.setattr(config, "CCC_SPAWN_DEFAULTS_FILE", tmp_path / "spawn-defaults.json")
    monkeypatch.setattr(config, "CCC_MODEL_POLICY_FILE", tmp_path / "policy.json")
    items = []
    monkeypatch.setattr(cli.q, "list_items", lambda **kw: [
        i for i in items if not kw.get("project") or i["project"] == kw["project"]])
    monkeypatch.setattr(mm, "_counts_and_items", lambda: {})
    for name in ("LIVE", "DEAD"):
        config.set_engine(name, "claude")
        config.set_model(name, "claude-sonnet-5")
    config.set_auto_drain("LIVE", True)
    return items


def _ns(**kw):
    base = dict(name="DEAD", apply=False, force=False, json=False, archived=False, all=False)
    base.update(kw)
    return argparse.Namespace(**base)


def _item(ref, status, project="DEAD"):
    return {"ref": ref, "project": project, "status": status, "title": "t",
            "created_at": "2026-01-01T00:00:00Z"}


def test_dry_run_changes_nothing(env, capsys):
    assert cli.cmd_queue_archive(_ns()) == 0
    assert "would archive" in capsys.readouterr().out
    assert not config.is_archived("DEAD")


def test_apply_archives(env):
    assert cli.cmd_queue_archive(_ns(apply=True)) == 0
    assert config.is_archived("DEAD") and not config.auto_drain("DEAD")
    assert "DEAD" not in config.all_queues()
    assert "DEAD" in config.all_queues(include_archived=True)


def test_refuses_drain_on_queue_even_with_force(env, capsys):
    """OPS-248: an empty drain-on queue may be an automation target; archiving
    it would silently turn its staffing off. Only an explicit drain off clears it."""
    assert cli.cmd_queue_archive(_ns(name="LIVE", apply=True, force=True)) == 1
    assert "wt drain off LIVE" in capsys.readouterr().err
    assert not config.is_archived("LIVE") and config.auto_drain("LIVE")
    config.set_auto_drain("LIVE", False)
    assert cli.cmd_queue_archive(_ns(name="LIVE", apply=True)) == 0
    assert config.is_archived("LIVE")


@pytest.mark.parametrize("status", ["awaiting_answer", "in_review", "in_progress"])
def test_refuses_with_waiting_or_review_tickets(env, capsys, status):
    """WT-36: an owner-blocked or in-review ticket must not be hidden by archiving."""
    env.append(_item("DEAD-2", status))
    assert cli.cmd_queue_archive(_ns(apply=True)) == 1
    assert "DEAD-2" in capsys.readouterr().err and not config.is_archived("DEAD")


def test_closed_tickets_do_not_block_archive(env):
    env.append(_item("DEAD-3", "closed"))
    assert cli.cmd_queue_archive(_ns(apply=True)) == 0


def test_refuses_with_open_tickets_unless_force(env, capsys):
    env.append(_item("DEAD-1", "open"))
    assert cli.cmd_queue_archive(_ns(apply=True)) == 1
    assert "DEAD-1" in capsys.readouterr().err and not config.is_archived("DEAD")
    assert cli.cmd_queue_archive(_ns(apply=True, force=True)) == 0
    assert config.is_archived("DEAD")


def test_force_archive_retires_only_existing_refs_and_restores_on_unarchive(env):
    from watchtower import owner_view

    retired = _item("DEAD-1", "open")
    retired.update(needs_input=True, block_question="missing synthetic commit",
                   gates=["plan", "cmd:echo hi"])
    env.append(retired)
    original = json.dumps(retired, sort_keys=True)
    assert cli.cmd_queue_archive(_ns(apply=True, force=True)) == 0
    assert config.ticket_is_archived(retired)
    assert "DEAD" not in {r["queue"] for r in health.all_status(items=list(env))}
    assert owner_view.build(list(env))["blocked"] == 0
    assert json.dumps(retired, sort_keys=True) == original
    assert "DEAD" in {r["queue"] for r in health.all_status(items=list(env), include_archived=True)}

    later = _item("DEAD-2", "open")
    later.update(needs_input=True, block_question="A real later question")
    env.append(later)
    assert not config.ticket_is_archived(later)
    assert next(r for r in health.all_status(items=list(env)) if r["queue"] == "DEAD")["depth"] == 2
    assert not config.is_archived("DEAD")
    assert not config.ticket_is_archived(retired)
    assert owner_view.build(list(env))["blocked"] == 2
    assert not config.auto_drain("DEAD")


def test_closed_tickets_do_not_block(env):
    env.append(_item("DEAD-1", "closed"))
    assert cli.cmd_queue_archive(_ns(apply=True)) == 0


def test_unknown_queue(env):
    assert cli.cmd_queue_archive(_ns(name="NOPE", apply=True)) == 1


def test_status_hides_archived_but_all_shows_it(env):
    env.extend([_item("DEAD-1", "closed"), _item("LIVE-1", "open", "LIVE")])
    cli.cmd_queue_archive(_ns(apply=True))
    names = lambda **kw: {r["queue"] for r in health.all_status(items=list(env), **kw)}
    assert names() == {"LIVE"}
    assert names(include_archived=True) == {"LIVE", "DEAD"}
    assert "DEAD" in {r["queue"] for r in health.all_status(project="DEAD", items=list(env))}


def test_status_shows_archived_queue_that_gets_a_new_ticket(env):
    """OPS-248: a ticket filed into an archived queue must not strand unseen."""
    env.append(_item("DEAD-1", "closed"))
    cli.cmd_queue_archive(_ns(apply=True))
    env.append(_item("DEAD-2", "open"))
    assert "DEAD" in {r["queue"] for r in health.all_status(items=list(env))}
    assert not config.is_archived("DEAD")
    assert "DEAD" in config.all_queues()
    assert not config.auto_drain("DEAD")


@pytest.mark.parametrize("status", ["open", "awaiting_answer", "in_review", "in_progress"])
def test_status_restores_queue_with_active_work(env, status):
    config.set_archived("DEAD", True)
    env.append(_item("DEAD-2", status))
    health.all_status(items=list(env))
    assert not config.is_archived("DEAD")
    assert not config.auto_drain("DEAD")


def test_enqueue_restores_archived_queue_and_dedupe_repairs_old_ticket(env, tmp_path, monkeypatch):
    monkeypatch.setenv("WATCHTOWER_STORE", str(tmp_path / "tickets.json"))
    monkeypatch.setenv("WATCHTOWER_ACTIVITY_LOG", str(tmp_path / "activity.log"))
    config.set_archived("DEAD", True)
    saved = cli.q.enqueue(note="New work", project="DEAD", dedupe_key="example")
    assert not config.is_archived("DEAD")
    assert not config.auto_drain("DEAD")
    config.set_archived("DEAD", True)
    again = cli.q.enqueue(note="Retry", project="DEAD", dedupe_key="example")
    assert again["ref"] == saved["ref"]
    assert not config.is_archived("DEAD")



def test_github_enqueue_restores_archived_queue(env, monkeypatch):
    from types import SimpleNamespace

    saved = _item("DEAD-8", "open")
    backend = SimpleNamespace(enqueue=lambda **kw: saved)
    monkeypatch.setattr(cli.q, "_github_backend_for_project", lambda project: backend)
    config.set_archived("DEAD", True)
    assert cli.q.enqueue(note="New issue", project="DEAD") == saved
    assert not config.is_archived("DEAD")
    assert not config.auto_drain("DEAD")


def test_models_migrate_skips_archived(env):
    assert {r["queue"] for r in mm.plan_migrate("sonnet-5", "sonnet-5-5")["rows"]} == {"LIVE", "DEAD"}
    cli.cmd_queue_archive(_ns(apply=True))
    assert {r["queue"] for r in mm.plan_migrate("sonnet-5", "sonnet-5-5")["rows"]} == {"LIVE"}
    assert {r["queue"] for r in mm.plan_unpin()["rows"]} == {"LIVE"}


def test_unarchive_restores_but_leaves_drain_off(env):
    cli.cmd_queue_archive(_ns(apply=True))
    assert cli.cmd_queue_unarchive(_ns()) == 0
    assert not config.is_archived("DEAD") and "DEAD" in config.all_queues()
    assert not config.auto_drain("DEAD")
    assert cli.cmd_queue_unarchive(_ns()) == 1


def test_queue_ls_filters(env, capsys):
    cli.cmd_queue_archive(_ns(apply=True))
    capsys.readouterr()
    cli.cmd_queue_ls(_ns(json=True))
    assert [r["queue"] for r in json.loads(capsys.readouterr().out)] == ["LIVE"]
    cli.cmd_queue_ls(_ns(json=True, archived=True))
    assert [r["queue"] for r in json.loads(capsys.readouterr().out)] == ["DEAD"]
    cli.cmd_queue_ls(_ns(json=True, all=True))
    assert len(json.loads(capsys.readouterr().out)) == 2


def test_queue_ls_names_the_project_each_queue_watches(env, capsys):
    """The issue-worker plugin finds a project's queue from this one call."""
    config.set_repo_path("LIVE", "/work/shop")
    config.set_github_repo("LIVE", "me/shop")
    config.set_backend("LIVE", "github")
    config.set_auto_drain("LIVE", False)
    capsys.readouterr()
    cli.cmd_queue_ls(_ns(json=True))
    row = next(r for r in json.loads(capsys.readouterr().out) if r["queue"] == "LIVE")
    assert (row["repo_path"], row["github_repo"], row["auto_drain"]) == ("/work/shop", "me/shop", False)
