"""Queue display groups: metadata editing, listing, and validation."""
import argparse
import json

import pytest

import watchtower.cli as cli
import watchtower.config as config


@pytest.fixture
def env(tmp_path, monkeypatch):
    monkeypatch.setattr(config, "CONFIG_FILE", tmp_path / "queue-config.json")
    monkeypatch.setattr(config, "CCC_SPAWN_DEFAULTS_FILE", tmp_path / "spawn-defaults.json")
    monkeypatch.setattr(config, "CCC_MODEL_POLICY_FILE", tmp_path / "policy.json")
    for name in ("LIVE", "DEAD"):
        config.set_engine(name, "claude")
        config.set_model(name, "claude-sonnet-5")


def _ns(**kw):
    base = dict(name="DEAD", group=None, clear=False, json=False, archived=False, all=False)
    base.update(kw)
    return argparse.Namespace(**base)


def test_queue_group_set_show_and_clear(env, capsys):
    assert cli.cmd_queue_group(_ns(group="  Ops   Team  ")) == 0
    assert config.queue_group("DEAD") == "Ops Team"
    assert config.get_queue_config("LIVE").get("queue_group") is None

    cli.cmd_queue_group(_ns())
    assert "DEAD: Ops Team" in capsys.readouterr().out

    assert cli.cmd_queue_group(_ns(clear=True)) == 0
    assert config.queue_group("DEAD") == ""
    cli.cmd_queue_group(_ns())
    assert "DEAD: (ungrouped)" in capsys.readouterr().out


def test_queue_group_rejects_overlong_and_conflicting_args(env, capsys):
    assert cli.cmd_queue_group(_ns(group="x" * 41)) == 2
    assert "at most 40" in capsys.readouterr().err
    assert cli.cmd_queue_group(_ns(group="Ops", clear=True)) == 2
    assert config.queue_group("DEAD") == ""


def test_queue_group_rejects_unknown_queue(env, capsys):
    assert cli.cmd_queue_group(_ns(name="NOPE", group="Ops")) == 1
    assert "unknown queue" in capsys.readouterr().err


def test_queue_ls_includes_group(env, capsys):
    config.set_queue_group("DEAD", "Ops")
    cli.cmd_queue_ls(_ns(json=True, all=True))
    rows = json.loads(capsys.readouterr().out)
    assert next(r for r in rows if r["queue"] == "DEAD")["group"] == "Ops"
    assert next(r for r in rows if r["queue"] == "LIVE")["group"] == ""
