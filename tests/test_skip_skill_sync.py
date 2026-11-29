"""WT_SKIP_SKILL_SYNC=1 keeps the service install from linking skills.

CCC asks its user before it adds skills to their agents, then runs `wt start`
with WT_SKIP_SKILL_SYNC=1 when the answer was no (or not given yet). Before
this, the first `wt start` linked all bundled skills into every harness anyway.
"""

from __future__ import annotations

import importlib

import pytest


@pytest.fixture()
def cli(tmp_path, monkeypatch):
    monkeypatch.setenv("HOME", str(tmp_path))
    import watchtower.cli as cli_mod
    importlib.reload(cli_mod)
    writes = []
    monkeypatch.setattr(cli_mod, "_use_systemd", lambda: False)
    monkeypatch.setattr(cli_mod, "_is_macos", lambda: True)
    monkeypatch.setattr(cli_mod, "_write_launchagent_plist", lambda: writes.append("plist"))
    from watchtower import skills_sync
    synced = []
    monkeypatch.setattr(skills_sync, "sync", lambda *a, **k: synced.append(1) or [])
    return cli_mod, writes, synced


@pytest.mark.parametrize("value", ["1", "true", "YES", "on"])
def test_skip_env_writes_service_without_skills(cli, monkeypatch, value):
    cli_mod, writes, synced = cli
    monkeypatch.setenv("WT_SKIP_SKILL_SYNC", value)
    cli_mod._write_service_file()
    assert writes == ["plist"]
    assert synced == []


@pytest.mark.parametrize("value", [None, "", "0", "no"])
def test_default_still_syncs(cli, monkeypatch, value):
    cli_mod, writes, synced = cli
    if value is None:
        monkeypatch.delenv("WT_SKIP_SKILL_SYNC", raising=False)
    else:
        monkeypatch.setenv("WT_SKIP_SKILL_SYNC", value)
    cli_mod._write_service_file()
    assert writes == ["plist"]
    assert synced == [1]
