"""A worker started by a narrow-PATH service still finds the user's own tools."""
import os

import pytest

from watchtower import cli, workers


@pytest.fixture
def user_bin(tmp_path, monkeypatch):
    monkeypatch.delenv("WT_USER_BIN")
    folder = tmp_path / ".local" / "bin"
    folder.mkdir(parents=True)
    monkeypatch.setenv("HOME", str(tmp_path))
    return str(folder)


def test_spawn_adds_missing_user_bin_last(user_bin, monkeypatch):
    monkeypatch.setenv("PATH", "/opt/node24/bin:/usr/bin:/bin")
    assert workers._spawn_env("w-1")["PATH"] == f"/opt/node24/bin:/usr/bin:/bin:{user_bin}"


def test_resume_adds_missing_user_bin(user_bin, monkeypatch):
    monkeypatch.setenv("PATH", "/usr/bin:/bin")
    assert cli._resume_env("claude", "sid")["PATH"].split(os.pathsep)[-1] == user_bin


def test_existing_order_is_kept(user_bin, monkeypatch):
    path = f"/first/bin:{user_bin}:/usr/bin"
    monkeypatch.setenv("PATH", path)
    assert workers._spawn_env("w-1")["PATH"] == path


def test_absent_folder_is_not_added(tmp_path, monkeypatch):
    monkeypatch.delenv("WT_USER_BIN")
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.setenv("PATH", "/usr/bin:/bin")
    assert workers._spawn_env("w-1")["PATH"] == "/usr/bin:/bin"


def test_empty_path_keeps_system_folders(user_bin):
    parts = workers.user_bin_env({"PATH": ""})["PATH"].split(os.pathsep)
    assert parts[-1] == user_bin and "/usr/bin" in parts


def test_sandbox_never_reaches_the_real_folder(monkeypatch):
    monkeypatch.setenv("PATH", "/usr/bin:/bin")
    assert workers._spawn_env("w-1")["PATH"] == "/usr/bin:/bin"
