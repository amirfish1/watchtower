"""Steerable Codex workers hosted on their own app-server (CODEX-CCC-WT-10).

Regression for OPS-155: a `codex exec` worker cannot be steered by anyone, so
queues (the default since OPS-237) host the worker thread on a private `codex app-server --listen
unix://` that other processes reach as extra clients.
"""

import json
import os
import stat
import subprocess
import sys
import tempfile
import textwrap
import time
from pathlib import Path

import pytest

# Fake `codex app-server --listen unix://SOCK`: a stdlib WebSocket server
# that answers thread/start + turn/start, and completes the turn only after a
# turn/steer for that turn arrives over ANY client connection. The steer text
# is echoed into turn/completed so the test sees it reached the owning server.
FAKE_CODEX = textwrap.dedent(r'''
    import base64, hashlib, json, os, socket, struct, sys, threading
    sock_path = sys.argv[sys.argv.index("--listen") + 1][len("unix://"):]
    if sys.platform.startswith("linux"):
        # Real codex outlives a SIGKILLed host mid-turn despite PR_SET_PDEATHSIG.
        import ctypes
        ctypes.CDLL(None).prctl(1, 0)  # Clear PR_SET_PDEATHSIG.
    srv = socket.socket(socket.AF_UNIX); srv.bind(sock_path); srv.listen(8)
    owner = {}
    def frame(obj):
        data = json.dumps(obj).encode(); n = len(data)
        head = struct.pack("!BB", 0x81, n) if n < 126 else struct.pack("!BBH", 0x81, 126, n)
        return head + data
    def serve(c):
        buf = b""
        while b"\r\n\r\n" not in buf: buf += c.recv(4096)
        head, buf = buf.split(b"\r\n\r\n", 1)
        key = [l.split(b":", 1)[1].strip() for l in head.split(b"\r\n") if l.lower().startswith(b"sec-websocket-key")][0]
        acc = base64.b64encode(hashlib.sha1(key + b"258EAFA5-E914-47DA-95CA-C5AB0DC85B11").digest())
        c.sendall(b"HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: " + acc + b"\r\n\r\n")
        def take(n):
            nonlocal buf
            while len(buf) < n:
                chunk = c.recv(65536)
                if not chunk: raise ConnectionError
                buf += chunk
            out, buf = buf[:n], buf[n:]; return out
        while True:
            b0, b1 = take(2); n = b1 & 0x7F
            if n == 126: n = struct.unpack("!H", take(2))[0]
            elif n == 127: n = struct.unpack("!Q", take(8))[0]
            mask = take(4); data = bytes(b ^ mask[i % 4] for i, b in enumerate(take(n)))
            if b0 & 0x0F == 0x8: return
            m = json.loads(data); method = m.get("method"); p = m.get("params") or {}
            if "id" not in m: continue
            if method == "initialize": res = {}
            elif method == "thread/start":
                res = {"thread": {"id": "11111111-2222-7333-8444-555555555555"}}
            elif method == "turn/start":
                owner["c"] = c; res = {"turn": {"id": "turn-1"}}
                if os.environ.get("WT_TEST_FIRST_TURN"):
                    with open(os.environ["WT_TEST_FIRST_TURN"], "w") as out:
                        json.dump(p["input"], out)
            elif method == "turn/steer":
                if p.get("expectedTurnId") != "turn-1":
                    c.sendall(frame({"id": m["id"], "error": {"message": "turn mismatch"}})); continue
                res = {"turnId": "turn-1"}
                owner["c"].sendall(frame({"method": "turn/completed", "params": {"threadId": p["threadId"],
                    "turn": {"id": "turn-1", "status": "completed", "steered": p["input"][0]["text"]}}}))
            else: res = {}
            c.sendall(frame({"id": m["id"], "result": res}))
    while True:
        conn, _ = srv.accept()
        threading.Thread(target=lambda: (lambda c: serve(c) if True else None)(conn), daemon=True).start()
''')


@pytest.fixture
def fake_app_server(wt_env, monkeypatch):
    fake = wt_env.bin / "codex"
    fake.write_text(f"#!{sys.executable}\n" + FAKE_CODEX)
    fake.chmod(fake.stat().st_mode | stat.S_IEXEC)

    # macOS pytest paths can exceed the Unix socket path limit. Use the same
    # short registry path in the host subprocess and the test's steering client.
    with (
        tempfile.TemporaryDirectory(prefix="wt-app-", dir="/tmp") as directory,
        monkeypatch.context() as registry_env,
    ):
        workers_file = Path(directory) / "workers.json"
        registry_env.setenv("WATCHTOWER_WORKERS_FILE", str(workers_file))
        registry_env.setattr(wt_env.workers, "WORKERS_FILE", workers_file)
        yield fake


def test_app_server_is_default_transport_and_exec_pin_keeps_settings(wt_env):
    """OPS-237: an unconfigured (e.g. newly created) codex queue spawns
    steerable app-server workers; an explicit exec pin survives and spawns
    exec with the same settings; clearing the pin restores the default."""
    wt = wt_env
    argv = wt.workers.build_drain_command("Q", "codex", "q-1", "/repo", model="gpt-x", effort="high")
    assert "watchtower.codex_app_worker" in " ".join(argv) and "exec" not in argv

    wt.config.set_codex_transport("Q", "exec")
    assert wt.config._queue_entry("Q").get("codex_transport") == "exec"
    exec_argv = wt.workers.build_drain_command("Q", "codex", "q-1", "/repo", model="gpt-x", effort="high")
    assert exec_argv[:2] == ["codex", "exec"]
    exec_overrides = [exec_argv[i + 1] for i, a in enumerate(exec_argv) if a in ("-c", "--config")]
    app_overrides = [argv[i + 1] for i, a in enumerate(argv) if a == "-c" and i > 2]
    assert exec_overrides and app_overrides == exec_overrides
    assert argv[argv.index("--model") + 1] == "gpt-x"
    assert argv[argv.index("--worker-id") + 1] == "q-1"
    assert argv[argv.index("--cwd") + 1] == "/repo"
    assert argv[-1] == exec_argv[-1]

    wt.config.set_codex_transport("Q", "")
    assert "watchtower.codex_app_worker" in " ".join(wt.workers.build_drain_command("Q", "codex", "q-1", "/repo"))


def test_second_process_steers_hosted_worker_through_its_own_server(wt_env, fake_app_server):
    """The real launch argv, as a real process: it advertises its thread, a
    separate client's deliver() steers the live turn on the worker's own
    server, and the worker exits 0 and withdraws its record on completion."""
    wt = wt_env
    from watchtower import codex_app_worker, codex_rpc

    wt.config.set_codex_transport("Q", "app-server")
    argv = wt.workers.build_drain_command("Q", "codex", "q-1", str(wt.tmp))
    argv[argv.index("--codex-bin") + 1] = str(fake_app_server)
    log = wt.tmp / "q-1.log"
    with open(log, "wb") as out:
        proc = subprocess.Popen(argv, cwd=wt.tmp, stdout=out, stderr=subprocess.STDOUT, start_new_session=True)
    try:
        thread_id = "11111111-2222-7333-8444-555555555555"
        deadline = time.monotonic() + 30
        while codex_app_worker.find_worker(thread_id) is None:
            assert time.monotonic() < deadline and proc.poll() is None, log.read_text()
            time.sleep(0.05)
        assert wt.workers.resolve_session_id_from_log(str(log)) == thread_id

        result = codex_rpc.deliver(thread_id, "STEER-TOKEN-7")
        assert proc.wait(30) == 0, log.read_text()
    finally:
        if proc.poll() is None:
            proc.kill()

    assert result["ok"] and result["via"] == "steer"
    events = [json.loads(line) for line in log.read_text().splitlines() if line.startswith("{")]
    completed = [e for e in events if e.get("method") == "turn/completed"]
    assert completed and completed[0]["params"]["turn"]["steered"] == "STEER-TOKEN-7"
    assert codex_app_worker.find_worker(thread_id) is None


@pytest.mark.parametrize("mode", ["legacy", "preclaim", "stop"])
def test_hosted_drain_gives_first_turn_the_existing_claim_result(
    wt_env, fake_app_server, monkeypatch, mode
):
    from watchtower import codex_app_worker, startup_check

    wt = wt_env
    home = wt.tmp / "home"
    brief = home / ".watchtower" / "learnings" / "WT.md"
    brief.parent.mkdir(parents=True)
    brief.write_text("Queue handoff\n")
    monkeypatch.setenv("HOME", str(home))
    first_turn = wt.tmp / "first-turn.json"
    monkeypatch.setenv("WT_TEST_FIRST_TURN", str(first_turn))
    ticket = wt.queue.enqueue(project="WT", title="Fresh fixture", note="Investigate fixture",
                              repo_path=str(wt.tmp))
    worker = "wt-00000001"
    argv = wt.workers.build_drain_command(
        "WT", "codex", worker, str(wt.tmp), model="gpt-x", preclaim=mode != "legacy",
    )
    argv[argv.index("--codex-bin") + 1] = str(fake_app_server)
    thread_id = "11111111-2222-7333-8444-555555555555"
    log = wt.tmp / "first-claim.log"
    wt.queue._log("SPAWN_PLAN", "reconcile_id=fixture cause=initial_staffing "
                  "eligible_after=0 requested=1 fixture=true", queue="WT")
    wt.queue._log("SPAWN_START", f"worker_id={worker}", queue="WT")
    with log.open("wb") as out:
        proc = subprocess.Popen(argv, cwd=wt.tmp, stdout=out, stderr=subprocess.STDOUT)
    try:
        deadline = time.monotonic() + 15
        if mode != "legacy":
            while '"type": "thread.started"' not in log.read_text():
                assert time.monotonic() < deadline and proc.poll() is None, log.read_text()
                time.sleep(0.05)
            assert not first_turn.exists()
            assert wt.queue.get(ticket["ref"])["status"] == "open"
        if mode == "stop":
            wt.workers.request_stop(worker)
        wt.workers.record_worker(proc.pid, "WT", "codex", worker, str(wt.tmp), str(log),
                                 model="gpt-x")
        wt.queue._log("SPAWN", f"worker_id={worker} reconcile_id=fixture", queue="WT")
        wt.queue._log("DISPATCH", f"{ticket['ref']} — spawned worker {worker}", queue="WT")
        while codex_app_worker.find_worker(thread_id) is None:
            assert time.monotonic() < deadline and proc.poll() is None, log.read_text()
            time.sleep(0.05)
        prompt = json.loads(first_turn.read_text())[0]["text"]
        saved = wt.queue.get(ticket["ref"])
        if mode == "legacy":
            assert "The launcher read the cold-start brief" not in prompt
            assert saved["status"] == "open"
        elif mode == "stop":
            payload = json.loads(prompt.split("\n")[-1])
            assert saved["status"] == "open"
            assert payload["initial_claim"] == {"stop": True}
        else:
            payload = json.loads(prompt.split("\n")[-1])
            assert payload["cold_start_brief"] == "Queue handoff\n"
            assert saved["claimed_by"] == worker and saved["claimed_session_id"] == thread_id
            assert saved["claim_proc"]["pid"] == proc.pid
            assert payload["initial_claim"]["ref"] == ticket["ref"]
            assert payload["initial_claim"]["claimed_by_you"] is True
            assert len([event for event in saved["history"] if event["event"] == "claim"]) == 1
        if mode != "stop":
            # The mock model is still waiting. Evaluate the same monitor as
            # production would after the 50s reported in CCC-858's receipt.
            enqueued = startup_check.instant(ticket["created_at"])
            verdict = startup_check.check(
                Path(os.environ["WATCHTOWER_ACTIVITY_LOG"]), since=enqueued - 1,
                now=enqueued + 50, lookup=wt.queue.get,
            )
            assert verdict["status"] == ("pass" if mode == "preclaim" else "fail"), verdict
            assert verdict["real_data"]
        assert codex_app_worker.steer(thread_id, "done")["ok"]
        assert proc.wait(10) == 0, log.read_text()
    finally:
        if proc.poll() is None:
            proc.terminate()
            proc.wait(15)


@pytest.mark.skipif(
    not sys.platform.startswith("linux"),
    reason="orphan sweep verifies the app-server via Linux /proc",
)
def test_server_orphaned_by_a_killed_host_is_stopped_by_the_sweep(wt_env, fake_app_server):
    """SIGKILL of the host mid-turn skips all its cleanup; the reconcile-tick
    sweep must still stop the server so no hidden writer keeps working."""
    import signal
    wt = wt_env
    from watchtower import codex_app_worker

    wt.config.set_codex_transport("Q", "app-server")
    argv = wt.workers.build_drain_command("Q", "codex", "q-2", str(wt.tmp))
    argv[argv.index("--codex-bin") + 1] = str(fake_app_server)
    proc = subprocess.Popen(argv, cwd=wt.tmp, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                            start_new_session=True)
    thread_id = "11111111-2222-7333-8444-555555555555"
    deadline = time.monotonic() + 30
    while codex_app_worker.find_worker(thread_id) is None:
        assert time.monotonic() < deadline and proc.poll() is None
        time.sleep(0.05)
    server_pid = codex_app_worker.find_worker(thread_id)["server_pid"]
    try:
        proc.send_signal(signal.SIGKILL)
        proc.wait(10)
        time.sleep(0.5)
        assert Path(f"/proc/{server_pid}").exists(), "fake should outlive its host, like codex"

        assert codex_app_worker.sweep_orphans() == 1
        deadline = time.monotonic() + 10
        while Path(f"/proc/{server_pid}").exists() and \
                Path(f"/proc/{server_pid}/stat").read_text().split(")")[1].split()[0] != "Z":
            assert time.monotonic() < deadline, "orphaned server still running"
            time.sleep(0.05)
        assert codex_app_worker.find_worker(thread_id) is None
        assert codex_app_worker.sweep_orphans() == 0
    finally:
        try:
            os.kill(server_pid, signal.SIGKILL)
        except OSError:
            pass
