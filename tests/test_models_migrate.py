"""`wt models migrate` / `unpin` (WT-7): resolution, dry-run, approval refusal,
floor warning, default rewrite."""
import argparse
import json

import pytest

import watchtower.cli as cli
import watchtower.config as config
import watchtower.models_migrate as mm


@pytest.fixture
def env(tmp_path, monkeypatch):
    monkeypatch.setattr(config, "CONFIG_FILE", tmp_path / "queue-config.json")
    defaults = tmp_path / "spawn-defaults.json"
    defaults.write_text(json.dumps({"worker_engine": "claude", "worker_model": "sonnet-5",
                                    "models": {"claude": "sonnet-5"}}))
    monkeypatch.setattr(config, "CCC_SPAWN_DEFAULTS_FILE", defaults)
    monkeypatch.setattr(config, "CCC_MODEL_POLICY_FILE", tmp_path / "policy.json")
    monkeypatch.delenv("WATCHTOWER_BLOCKED_MODELS", raising=False)
    items = []
    monkeypatch.setattr(mm, "_counts_and_items", lambda: {"B": items})
    for q, m in (("A", "claude-sonnet-5"), ("B", "claude-opus-5-5"), ("C", "")):
        config.set_engine(q, "claude")
        config.set_model(q, m)
    return type("E", (), {"defaults": defaults, "items": items, "tmp": tmp_path})


def _ns(**kw):
    base = dict(from_model="claude-sonnet-5", to_model="claude-sonnet-5-5", queues=None,
                to_engine=None, include_default=False, apply=False, json=False)
    base.update(kw)
    return argparse.Namespace(**base)


def test_plan_lists_pinned_and_inherited_queues(env):
    plan = mm.plan_migrate("sonnet-5", "sonnet-5-5")
    rows = {r["queue"]: r for r in plan["rows"]}
    assert set(rows) == {"A", "C"}            # B is on opus-5-5
    assert rows["A"]["source"] == "pinned" and rows["C"]["source"] == "default"


def test_dry_run_writes_nothing(env, capsys):
    assert cli.cmd_models_migrate(_ns()) == 0
    out = capsys.readouterr().out
    assert "dry run" in out and "A " in out
    assert config.raw_model("A") == "claude-sonnet-5"


def test_apply_changes_only_pinned_matches(env):
    assert cli.cmd_models_migrate(_ns(apply=True)) == 0
    assert config.raw_model("A") == "claude-sonnet-5-5"
    assert config.raw_model("B") == "claude-opus-5-5"
    assert "model" not in config.get_queue_config("C")     # inherited stays unpinned
    assert json.loads(env.defaults.read_text())["worker_model"] == "sonnet-5"


def test_include_default_writes_canonical_ids(env, capsys):
    assert cli.cmd_models_migrate(_ns(to_model="sonnet-5-5", apply=True, include_default=True)) == 0
    data = json.loads(env.defaults.read_text())
    assert data["worker_model"] == data["models"]["claude"] == "claude-sonnet-5-5"
    assert config.raw_model("C") == "claude-sonnet-5-5"
    assert "worker_model" in capsys.readouterr().out


def test_include_default_can_normalize_the_existing_model(env):
    plan = mm.plan_migrate("sonnet-5", "claude-sonnet-5", include_default=True)
    assert {change["key"] for change in plan["default_changes"]} == {"worker_model", "models.claude"}
    mm.apply_migrate(plan)
    assert not mm.plan_migrate("sonnet-5", "claude-sonnet-5", include_default=True)["default_changes"]


def test_unapproved_target_refused(env, capsys):
    assert cli.cmd_models_migrate(_ns(to_model="claude-nonsense-9", apply=True)) == 1
    assert "not an approved model" in capsys.readouterr().err
    assert config.raw_model("A") == "claude-sonnet-5"


def test_cross_engine_needs_engine_flag(env, capsys):
    assert cli.cmd_models_migrate(_ns(to_model="gpt-5.5", apply=True)) == 1
    assert config.raw_model("A") == "claude-sonnet-5"
    assert "cross-engine" in capsys.readouterr().err


def test_floor_warning_for_open_tickets(env):
    env.items.append({"ref": "B-9", "status": "open", "model_floor": "claude-opus-5-5"})
    plan = mm.plan_migrate("claude-opus-5-5", "claude-sonnet-5")
    assert any("B-9" in w and "BLOCK" in w for w in plan["warnings"])


def test_blocked_queue_model_warns(env):
    (env.tmp / "policy.json").write_text(json.dumps({"blocked_models": ["claude-opus-5-5"]}))
    plan = mm.plan_migrate("claude-sonnet-5", "claude-sonnet-5-5")
    assert any(w.startswith("B:") and "blocked" in w for w in plan["warnings"])


def test_unpin_clears_explicit_model(env):
    ns = argparse.Namespace(queues=None, all_matching="claude-opus-5-5", apply=True, json=False)
    assert cli.cmd_models_unpin(ns) == 0
    assert "model" not in config.get_queue_config("B")
    assert config.raw_model("B") == "claude-sonnet-5"       # follows the default now
    assert config.get_queue_config("A")["model"] == "claude-sonnet-5"


def test_unpin_requires_selector(env):
    assert cli.cmd_models_unpin(argparse.Namespace(queues=None, all_matching=None,
                                                   apply=False, json=False)) == 2


@pytest.fixture
def retired(env, monkeypatch):
    # Retire both the builder pin and its inherited fallback after configuration.
    for role in config.ROLE_KEYS:
        config.set_role("B", role, "claude", "opus-5-5")
    config.set_role("A", "planner", "claude", "opus-5-5")
    config.set_engine("A", "codex")
    config.set_model("A", "gpt-5.5")
    config.set_engine("OLD", "claude")
    config.set_model("OLD", "opus-5-5")
    config.set_archived("OLD", True)
    catalog = mm.models.catalog
    monkeypatch.setattr(mm.models, "catalog", lambda eng: (
        ("claude-opus-5-6", "claude-sonnet-5-6") if eng == "claude" else catalog(eng)))
    return env


def test_retired_pins_preview_and_scoped_apply(retired, capsys):
    before = config.CONFIG_FILE.read_bytes(), retired.defaults.read_bytes()
    assert cli.cmd_models_migrate(_ns(from_model="opus-5-5", to_model="opus-5-6",
                                      json=True)) == 0
    plan = json.loads(capsys.readouterr().out)
    assert before == (config.CONFIG_FILE.read_bytes(), retired.defaults.read_bytes())
    assert not plan["refused"]
    assert {(r["queue"], r["source"]) for r in plan["rows"]} == {
        ("A", "planner"), ("B", "pinned"), *(("B", role) for role in config.ROLE_KEYS)}
    assert all(r["model"] == "claude-opus-5-5" and r["engine"] == "claude"
               for r in plan["rows"])
    assert any("claude-sonnet-5" in w and "claude-opus-5-5" in w for w in plan["warnings"])
    assert len(mm.apply_migrate(plan)) == 1
    assert config.model("B") == "claude-opus-5-6"
    assert config.model("A") == "gpt-5.5"
    assert config.get_queue_config("OLD")["model"] == "claude-opus-5-5"
    for role in config.ROLE_KEYS:
        assert config.role_override("B", role) == ("claude", "claude-opus-5-5")


def test_retired_defaults_do_not_mask_pins_or_become_fallbacks(retired):
    assert config.model("B") == config.raw_model("C") == config.fallback_model("claude") == ""
    assert "claude-sonnet-5" in config.model_pin_warning("C")
    assert config.policy_fallback_model("claude") == "claude-opus-5-6"
    plan = mm.plan_migrate("sonnet-5", "sonnet-5-6", include_default=True)
    assert [(r["queue"], r["source"]) for r in plan["rows"]] == [("C", "default")]
    assert {ch["key"] for ch in plan["default_changes"]} == {"worker_model", "models.claude"}
    assert mm.plan_unpin(queues=["B"])["rows"][0]["after"] == "(engine ambient default)"
    data = json.loads(retired.defaults.read_text())
    data["models"]["claude"] = "sonnet-5-6"
    retired.defaults.write_text(json.dumps(data))
    assert config.model("B") == "claude-sonnet-5-6"
    assert not mm.plan_migrate("sonnet-5-6", "opus-5-6", queues=["B"])["rows"]
    assert config.get_queue_config("B")["model"] == "claude-opus-5-5"


def test_retired_default_cannot_receive_cross_engine_target(retired):
    with pytest.raises(ValueError, match="different engine"):
        mm.plan_migrate("claude-sonnet-5", "gpt-5.5", engine="codex", include_default=True)
