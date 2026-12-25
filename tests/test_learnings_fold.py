"""WT-198: folding pending learnings loses no line, whoever folds or dies."""
import json
import os
import subprocess
import sys
import textwrap
from pathlib import Path

import pytest

from watchtower import learnings, workers
from watchtower.cli import main

ROOT = Path(__file__).resolve().parent.parent


@pytest.fixture()
def home(tmp_path, monkeypatch):
    d = tmp_path / "learnings"
    d.mkdir()
    monkeypatch.setenv("WATCHTOWER_LEARNINGS_DIR", str(d))
    (d / "Q.md").write_text("# Q\n")
    return d


def _append(home, line):
    with open(home / "Q.pending.md", "a") as fh:
        fh.write(line + "\n")


def _add_to_draft(r):
    with open(r["draft"], "a") as fh:
        fh.write(r["lines"])


def _visible(home):
    return sorted(p.name for p in home.iterdir() if p.name != ".Q.fold.lock")


def test_concurrent_folds_and_appends_lose_no_line(home):
    folder = textwrap.dedent("""
        import sys, time
        from watchtower import learnings
        me, saves, end = sys.argv[1], 0, time.monotonic() + 40
        while saves < 6 and time.monotonic() < end:
            r = learnings.fold("Q", me)
            if r["status"] == "busy" or not r["lines"]:
                if r["status"] != "busy":
                    learnings.release("Q", r["token"])
                time.sleep(0.01)
                continue
            text = open(r["draft"]).read()
            time.sleep(0.05)
            open(r["draft"], "w").write(text + r["lines"])
            learnings.save("Q", r["token"])
            saves += 1
        print(saves)
    """)
    writer = textwrap.dedent("""
        import os, sys, time
        for n in range(150):
            with open(os.path.join(os.environ["WATCHTOWER_LEARNINGS_DIR"], "Q.pending.md"), "a") as fh:
                fh.write(f"- {sys.argv[1]} {n}\\n")
            time.sleep(0.01)
    """)
    env = dict(os.environ, PYTHONPATH=str(ROOT))
    procs = [subprocess.Popen([sys.executable, "-c", code, name], env=env, text=True,
                              stdout=subprocess.PIPE, stderr=subprocess.PIPE)
             for code, name in ((folder, "w1"), (folder, "w2"), (writer, "a"), (writer, "b"))]
    outs = [p.communicate(timeout=60) for p in procs]
    assert [p.returncode for p in procs] == [0] * 4, outs
    assert int(outs[0][0]) and int(outs[1][0])  # both really folded
    for _ in range(2):
        r = learnings.fold("Q", "last")
        _add_to_draft(r)
        learnings.save("Q", r["token"], unchanged_ok=True)
    got = (home / "Q.md").read_text().splitlines()
    assert sorted(got) == sorted(["# Q"] + [f"- {w} {n}" for w in "ab" for n in range(150)])
    assert _visible(home) == ["Q.md"]


def test_second_folder_is_refused_and_new_lines_wait(home):
    _append(home, "- one")
    r = learnings.fold("Q", "w1")
    assert r["lines"] == "- one\n" and not r["recovered"]
    _append(home, "- two")
    assert learnings.fold("Q", "w2")["status"] == "busy"
    _add_to_draft(r)
    assert learnings.save("Q", r["token"])["pending_lines"] == 1
    assert (home / "Q.md").read_text() == "# Q\n- one\n"
    assert (home / "Q.pending.md").read_text() == "- two\n"


def test_append_that_lands_in_the_renamed_file_is_carried_over(home):
    _append(home, "- one")
    with open(home / "Q.pending.md", "a") as slow:  # opened before the rename
        r = learnings.fold("Q", "w1")
        slow.write("- late\n")
    _append(home, "- two")
    _add_to_draft(r)
    learnings.save("Q", r["token"])
    assert (home / "Q.pending.md").read_text() == "- two\n- late\n"


def _worker_record(pid):
    workers._save({"workers": [{"worker_id": "w1", "queue": "Q", "engine": "claude", "pid": pid,
                                "pid_started": workers._pid_start_token(pid)}]})


def test_worker_registry_is_not_the_hosts():
    assert workers.WORKERS_FILE != Path.home() / ".watchtower" / "workers.json"


def test_dead_holder_is_recovered_at_once(home):
    holder = subprocess.Popen(["sleep", "60"])
    try:
        _worker_record(holder.pid)
        _append(home, "- one")
        old = learnings.fold("Q", "w1")
        _append(home, "- two")
        assert learnings.fold("Q", "w2")["status"] == "busy"  # alive: keeps it
    finally:
        holder.kill()
        holder.wait()
    r = learnings.fold("Q", "w2")
    assert r["recovered"] and r["lines"] == "- one\n"  # the leftover comes first
    with pytest.raises(learnings.FoldError, match="no longer yours"):
        learnings.save("Q", old["token"])
    _add_to_draft(r)
    assert learnings.save("Q", r["token"])["pending_lines"] == 1
    r = learnings.fold("Q", "w2")
    _add_to_draft(r)
    learnings.save("Q", r["token"])
    assert (home / "Q.md").read_text() == "# Q\n- one\n- two\n"
    assert _visible(home) == ["Q.md"]


def test_holder_without_a_process_record_expires(home, monkeypatch):
    _append(home, "- one")
    learnings.fold("Q", "some-session")
    assert learnings.fold("Q", "w2")["status"] == "busy"
    real = learnings.time.time
    monkeypatch.setattr(learnings.time, "time", lambda: real() + learnings.LEASE_S + 1)
    assert learnings.fold("Q", "w2")["recovered"]


def test_failed_publish_keeps_the_lines(home, monkeypatch):
    _append(home, "- one")
    r = learnings.fold("Q", "w1")
    _add_to_draft(r)

    def boom(*a):
        raise OSError("disk full")
    with monkeypatch.context() as m:
        m.setattr(learnings.storage.os, "replace", boom)
        with pytest.raises(OSError):
            learnings.save("Q", r["token"])
    assert (home / "Q.md").read_text() == "# Q\n"
    assert (home / "Q.merging.md").read_text() == "- one\n"
    learnings.save("Q", r["token"])
    assert (home / "Q.md").read_text() == "# Q\n- one\n"


def test_hand_edit_during_a_fold_is_not_overwritten(home):
    _append(home, "- one")
    r = learnings.fold("Q", "w1")
    _add_to_draft(r)
    (home / "Q.md").write_text("# Q\n- by hand\n")
    with pytest.raises(learnings.FoldError, match="was edited"):
        learnings.save("Q", r["token"])
    again = learnings.fold("Q", "w1")
    assert again["main_changed"] and again["token"] == r["token"]
    assert Path(again["draft"]).read_text() == "# Q\n- one\n"  # draft kept
    Path(again["draft"]).write_text("# Q\n- by hand\n- one\n")
    learnings.save("Q", again["token"])
    assert (home / "Q.md").read_text() == "# Q\n- by hand\n- one\n"


def test_cli_round_trip(home, capsys):
    os.chmod(home / "Q.md", 0o664)
    _append(home, "- one")
    assert main(["learnings", "fold", "-q", "q", "--worker", "w1", "--json"]) == 0
    r = json.loads(capsys.readouterr().out)
    assert main(["learnings", "fold", "-q", "Q", "--worker", "w2"]) == 3
    assert "w1 is folding Q" in capsys.readouterr().out
    # An untouched draft would drop the line.
    assert main(["learnings", "save", "-q", "Q", "--token", r["token"]]) == 1
    assert "no edits" in capsys.readouterr().err
    assert main(["learnings", "release", "-q", "Q", "--token", r["token"]]) == 0
    capsys.readouterr()
    assert main(["learnings", "fold", "-q", "Q", "--worker", "w2"]) == 0
    out = capsys.readouterr().out
    assert "- one" in out and "did not finish" in out
    token = out.split("--token ")[1].split()[0]
    assert main(["learnings", "save", "-q", "Q", "--token", token, "--unchanged-ok"]) == 0
    assert _visible(home) == ["Q.md"]
    assert (home / "Q.md").stat().st_mode & 0o777 == 0o664
